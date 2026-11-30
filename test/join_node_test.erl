-module(join_node_test).

-include_lib("eunit/include/eunit.hrl").

%%
%% Deterministic tests for the parts based joining of the join node.
%%
%% These drive ered_node_join directly (no flow files, no websockets) and
%% capture the joined message by wiring the join node to a receiving process
%% registered in the pg group that the node lookup consults.
%%

join_setup() ->
    case whereis(pg) of
        undefined -> {ok, _} = pg:start_link(), ok;
        _ -> ok
    end.

%%
%% Create a receiver and register it in the pg group used by nodeid_to_pid/2
%% so that the join node's outgoing message can be captured.
receiver_pg(WsName, NodeId) ->
    Parent = self(),
    Pid = spawn_link(fun() -> receiver_loop(Parent) end),
    case pg:join(ered_nodes:get_node_name(WsName, NodeId), Pid) of
        ok -> ok;
        {error, {already_started, Pid}} -> ok
    end,
    Pid.

receiver_loop(Parent) ->
    receive
        {stop, _} ->
            ok;
        {'$gen_cast', {incoming, Msg}} ->
            Parent ! {incoming, Msg},
            receiver_loop(Parent);
        _ ->
            receiver_loop(Parent)
    end.

%%
%% Build the join node state exactly as start/2 would for auto mode, without
%% starting a gen_server process.
make_join(WsName, WireTo) ->
    #{
        <<"id">> => <<"join1">>,
        <<"type">> => <<"join">>,
        <<"z">> => <<"flow1">>,
        <<"mode">> => <<"auto">>,
        <<"build">> => <<"array">>,
        <<"property">> => <<"payload">>,
        <<"propertyType">> => <<"msg">>,
        <<"useparts">> => true,
        <<"count">> => <<>>,
        <<"wires">> => [[WireTo]],
        '_ws' => WsName,
        '_join_mode' => auto,
        '_join_inflight' => #{}
    }.

part(GroupId, Count, Index, Len, Payload) ->
    #{
        <<"payload">> => Payload,
        <<"parts">> => #{
            <<"id">> => GroupId,
            <<"count">> => Count,
            <<"index">> => Index,
            <<"len">> => Len,
            <<"type">> => <<"array">>
        }
    }.

%% Empty the test process mailbox so that messages emitted by a previous test
%% cannot be picked up by the next one.
flush_mailbox() ->
    receive
        _ -> flush_mailbox()
    after 0 ->
        ok
    end.

%% Feed messages one by one, returning the final NodeDef state. The _ws key
%% is added so that post_completed and node routing can resolve the websocket
%% name (as a real message delivered by a node would carry it).
feed(_WsName, NodeDef, []) ->
    NodeDef;
feed(WsName, NodeDef, [Msg | Rest]) ->
    Msg2 = maps:put('_ws', WsName, Msg),
    {handled, NodeDef2, _} = ered_node_join:handle_msg({incoming, Msg2}, NodeDef),
    feed(WsName, NodeDef2, Rest).

%%
%% Two parts with count 2. The join must emit a single message with payload
%% [a, b] built from the first message.
auto_join_two_parts_test() ->
    join_setup(),
    WsName = join_test_ws,
    _Pid = receiver_pg(WsName, <<"downstream1">>),
    NodeDef = make_join(WsName, <<"downstream1">>),
    flush_mailbox(),
    ND1 = feed(WsName, NodeDef, [part(<<"g">>, 2, 1, 1, <<"b">>)]),
    %% group must not be complete after one message
    ?assertEqual([<<"g">>], maps:keys(maps:get('_join_inflight', ND1))),
    ND2 = feed(WsName, ND1, [part(<<"g">>, 2, 0, 1, <<"a">>)]),
    ?assertEqual(#{}, maps:get('_join_inflight', ND2)),
    receive
        {incoming, Msg} ->
            ?assertEqual([<<"a">>, <<"b">>], maps:get(<<"payload">>, Msg)),
            ?assertNot(maps:is_key(<<"parts">>, Msg))
    after 1000 ->
        ?assert(false)
    end,
    ok.

%%
%% Independent groups keyed by parts.id must not interfere with each other.
auto_join_concurrent_groups_test() ->
    join_setup(),
    WsName = join_test_ws2,
    _Pid = receiver_pg(WsName, <<"downstream2">>),
    NodeDef = make_join(WsName, <<"downstream2">>),
    ND1 = feed(WsName, NodeDef, [part(<<"g1">>, 2, 0, 1, <<"a1">>)]),
    ND2 = feed(WsName, ND1, [part(<<"g2">>, 2, 0, 1, <<"b1">>)]),
    ?assertEqual(2, maps:size(maps:get('_join_inflight', ND2))),
    ND3 = feed(WsName, ND2, [part(<<"g1">>, 2, 1, 1, <<"a2">>)]),
    ?assertEqual([<<"g2">>], maps:keys(maps:get('_join_inflight', ND3))),
    ND4 = feed(WsName, ND3, [part(<<"g2">>, 2, 1, 1, <<"b2">>)]),
    ?assertEqual(#{}, maps:get('_join_inflight', ND4)),
    ok.

%%
%% arraySplt > 1 means each part is itself a list and should be flattened.
auto_join_flatten_test() ->
    join_setup(),
    WsName = join_test_ws3,
    _Pid = receiver_pg(WsName, <<"downstream3">>),
    NodeDef = make_join(WsName, <<"downstream3">>),
    flush_mailbox(),
    M0 = part(<<"g">>, 2, 0, 2, [<<"a">>, <<"b">>]),
    M1 = part(<<"g">>, 2, 1, 2, [<<"c">>, <<"d">>]),
    _ND = feed(WsName, NodeDef, [M0, M1]),
    receive
        {incoming, Msg} ->
            ?assertEqual(
                [<<"a">>, <<"b">>, <<"c">>, <<"d">>],
                maps:get(<<"payload">>, Msg)
            )
    after 1000 ->
        ?assert(false)
    end,
    ok.

%%
%% Missing parts in auto mode must not crash and must not emit anything.
auto_join_missing_parts_test() ->
    join_setup(),
    WsName = join_test_ws4,
    _Pid = receiver_pg(WsName, <<"downstream4">>),
    NodeDef = make_join(WsName, <<"downstream4">>),
    ND = feed(WsName, NodeDef, [#{<<"payload">> => <<"x">>}]),
    ?assertEqual(#{}, maps:get('_join_inflight', ND)),
    ok.
