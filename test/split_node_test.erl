-module(split_node_test).

-include_lib("eunit/include/eunit.hrl").

%%
%% Deterministic test for the split node's msg.parts handling.
%%
%% The split node must generate ONE parts id for the whole split run and copy
%% it onto every emitted message. The join node groups messages by
%% msg.parts.id, so a fresh id per message would prevent joining.
%%
%% These drive ered_node_split directly (no flow files, no websockets) and
%% capture the emitted messages by wiring the split node to a receiving
%% process registered in the pg group that the node lookup consults.
%%

split_setup() ->
    case whereis(pg) of
        undefined -> {ok, _} = pg:start_link(), ok;
        _ -> ok
    end.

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

flush_mailbox() ->
    receive
        _ -> flush_mailbox()
    after 0 ->
        ok
    end.

make_split(WsName, WireTo) ->
    #{
        <<"id">> => <<"split1">>,
        <<"type">> => <<"split">>,
        <<"z">> => <<"flow1">>,
        <<"property">> => <<"payload">>,
        <<"wires">> => [[WireTo]],
        '_ws' => WsName
    }.

collect(N) ->
    collect(N, []).

collect(0, Acc) ->
    lists:reverse(Acc);
collect(N, Acc) ->
    receive
        {incoming, Msg} ->
            collect(N - 1, [Msg | Acc])
    after 1000 ->
        Acc
    end.

%%
%% Splitting a three element array must produce three messages that all share
%% the same parts.id, have distinct indices and a common count of three.
split_array_shares_part_id_test() ->
    split_setup(),
    WsName = split_test_ws,
    _Pid = receiver_pg(WsName, <<"downstream">>),
    NodeDef = make_split(WsName, <<"downstream">>),
    flush_mailbox(),

    Msg = #{
        <<"payload">> => [<<"a">>, <<"b">>, <<"c">>],
        '_msgid' => <<"orig">>,
        '_ws' => WsName
    },
    {handled, _NodeDef2, _} = ered_node_split:handle_msg(
        {incoming, Msg}, NodeDef
    ),

    [M1, M2, M3] = collect(3),

    P1 = maps:get(<<"parts">>, M1),
    P2 = maps:get(<<"parts">>, M2),
    P3 = maps:get(<<"parts">>, M3),

    ?assertEqual(maps:get(<<"id">>, P1), maps:get(<<"id">>, P2)),
    ?assertEqual(maps:get(<<"id">>, P1), maps:get(<<"id">>, P3)),

    ?assertEqual(3, maps:get(<<"count">>, P1)),
    ?assertEqual(3, maps:get(<<"count">>, P2)),
    ?assertEqual(3, maps:get(<<"count">>, P3)),

    ?assertEqual(0, maps:get(<<"index">>, P1)),
    ?assertEqual(1, maps:get(<<"index">>, P2)),
    ?assertEqual(2, maps:get(<<"index">>, P3)),

    ?assertEqual(<<"a">>, maps:get(<<"payload">>, M1)),
    ?assertEqual(<<"b">>, maps:get(<<"payload">>, M2)),
    ?assertEqual(<<"c">>, maps:get(<<"payload">>, M3)),
    ok.
