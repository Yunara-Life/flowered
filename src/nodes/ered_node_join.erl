-module(ered_node_join).

-behaviour(ered_node).

-export([start/2]).
-export([handle_msg/2]).
-export([handle_event/2]).

%%
%% join node is the companion of the split node that generates many messages
%% from a single message. The join node collects these together again and
%% sends them out as a single message.
%%
%% Two modes are supported:
%%
%%  * "auto"   - the group is driven entirely by the "parts" attribute that
%%               the split node adds to each message. The number of messages
%%               to collect comes from parts.count and the group is identified
%%               by parts.id. This is the standard Node-RED workflow:
%%                   Split -> ... -> Join
%%               and requires no manual configuration.
%%
%%  * "custom" - a manually configured number of messages are collected, e.g.
%%               counting them (parts not used) or using the parts count as
%%               the collection target (when useparts is true and count is
%%               empty).
%%
%% Possible attributes:
%%
%%       "mode": "custom",       <<---- "auto" or "custom"
%%       "build": "array",       <<---- send out as array, aka list
%%       "property": "",
%%       "propertyType": "full", <<---- collect the entire msg object
%%       "key": "topic",
%%       "joiner": "\\n",
%%       "joinerType": "str",
%%       "useparts": false,      <<---- parts is set by the split node
%%       "accumulate": false,
%%       "timeout": "",          <<---- wait this long after the first message before sending
%%       "count": "24",          <<---- wait for 24 messages before sending
%%       "reduceRight": false,
%%       "reduceExp": "",
%%       "reduceInit": "",
%%       "reduceInitType": "",
%%       "reduceFixup": "",
%%
%% Only array builds are supported. The joined message is built from the
%% first message that arrives in the group (its payload is replaced with the
%% collected list).
%%

-import(ered_nodes, [
    jstr/2,
    send_msg_to_connected_nodes/2
]).
-import(ered_nodered_comm, [
    unsupported/3
]).
-import(ered_message_exchange, [
    post_completed/2
]).
-import(ered_messages, [
    delete_prop/2,
    get_prop/2,
    retrieve_prop_value/2,
    set_prop_value/3
]).

%%
%%
start(NodeDef, WsName) ->
    Mode = maps:get(<<"mode">>, NodeDef, <<"auto">>),

    NodeDef2 =
        case Mode of
            <<"auto">> ->
                %% entirely parts driven, nothing else to configure
                NodeDef#{
                    '_join_mode' => auto,
                    '_join_inflight' => #{}
                };
            <<"custom">> ->
                use_custom(NodeDef, WsName);
            _ ->
                unsupported(
                    NodeDef,
                    {websocket, WsName},
                    jstr("mode ~p", [Mode])
                ),
                maps:put('_join_mode', unsupported, NodeDef)
        end,
    ered_node:start(NodeDef2, ?MODULE).

%%
%% Custom mode is either a manual count (parts not used) or, when useparts
%% is true and no count is configured, the parts based collection.
use_custom(NodeDef, WsName) ->
    Build = maps:get(<<"build">>, NodeDef, <<"array">>),
    PropType = maps:get(<<"propertyType">>, NodeDef, <<"msg">>),
    UseParts = maps:get(<<"useparts">>, NodeDef, true),
    Count = maps:get(<<"count">>, NodeDef, <<>>),

    case Build of
        <<"array">> ->
            case {UseParts, convert_to_int(Count)} of
                {true, {ok, 0}} ->
                    NodeDef#{
                        '_join_mode' => parts_custom,
                        '_join_inflight' => #{}
                    };
                {true, error} ->
                    NodeDef#{
                        '_join_mode' => parts_custom,
                        '_join_inflight' => #{}
                    };
                {_, {ok, Cnt}} when Cnt > 0 ->
                    start_manual(NodeDef, PropType, Cnt);
                _ ->
                    unsupported(
                        NodeDef,
                        {websocket, WsName},
                        jstr("Node Config ~p", [NodeDef])
                    ),
                    maps:put('_join_mode', unsupported, NodeDef)
            end;
        _ ->
            unsupported(
                NodeDef,
                {websocket, WsName},
                jstr("build ~p", [Build])
            ),
            maps:put('_join_mode', unsupported, NodeDef)
    end.

%%
%%
start_manual(NodeDef, PropType, Cnt) ->
    case PropType of
        <<"msg">> ->
            NodeDef#{
                '_join_mode' => manual,
                '_join_inflight' => #{},
                '_is_manually_collecting' =>
                    {ok, Cnt, maps:find(<<"property">>, NodeDef), []}
            };
        <<"full">> ->
            NodeDef#{
                '_join_mode' => manual,
                '_join_inflight' => #{},
                '_is_manually_collecting' => {ok, Cnt, {entire_msg}, []}
            };
        _ ->
            NodeDef#{'_join_mode' => unsupported}
    end.

%%
%%
convert_to_int(Val) when is_integer(Val) ->
    {ok, Val};
convert_to_int(Val) when is_float(Val) ->
    {ok, erlang:element(1, string:to_integer(io_lib:format("~p", [Val])))};
convert_to_int(Val) ->
    case string:to_float(Val) of
        {error, _} ->
            case string:to_integer(Val) of
                {error, _} ->
                    error;
                {V, _} ->
                    {ok, V}
            end;
        {V, _} ->
            %% V is now a float and the guard 'is_float' will catch it now
            {ok, convert_to_int(V)}
    end.

%%
%%
handle_event(_, NodeDef) ->
    NodeDef.

%%
%% parts based collection. This is used by both "auto" mode and the "custom"
%% mode where useparts is true and no count was configured.
%%
handle_parts(NodeDef, Msg) ->
    case maps:find(<<"parts">>, Msg) of
        {ok, Parts} ->
            case maps:find(<<"id">>, Parts) of
                {ok, PartId} ->
                    collect_part(NodeDef, Msg, Parts, PartId);
                _ ->
                    unsupported(
                        NodeDef,
                        Msg,
                        "Message missing msg.parts.id - cannot join"
                    ),
                    {NodeDef, dont_send_complete_msg}
            end;
        _ ->
            unsupported(
                NodeDef,
                Msg,
                "Message missing msg.parts property - cannot join"
            ),
            {NodeDef, dont_send_complete_msg}
    end.

%%
%%
collect_part(NodeDef, Msg, Parts, PartId) ->
    Prop = parts_property(NodeDef, Parts),
    Index = parts_index(Parts),
    Value = retrieve_prop_value(Prop, Msg),
    Inflight = maps:get('_join_inflight', NodeDef, #{}),

    Group =
        case maps:find(PartId, Inflight) of
            {ok, G} ->
                G;
            error ->
                #{
                    count => parts_count(Parts),
                    len => parts_len(Parts),
                    prop => Prop,
                    first => Msg,
                    values => []
                }
        end,

    Values = [{Index, Value, Msg} | maps:get(values, Group)],
    Group2 = maps:put(values, Values, Group),
    Target = maps:get(count, Group2),
    IsComplete =
        maps:is_key(<<"complete">>, Msg) orelse
            (is_integer(Target) andalso Target > 0 andalso
                length(Values) >= Target),

    case IsComplete of
        true ->
            {complete_group(NodeDef, PartId, Group2), dont_send_complete_msg};
        false ->
            Inflight2 = maps:put(PartId, Group2, Inflight),
            {maps:put('_join_inflight', Inflight2, NodeDef),
                dont_send_complete_msg}
    end.

%%
%% Determine which property to collect. In auto mode the split node tells us
%% which property it split on via parts.property. In custom mode the node
%% configuration wins.
parts_property(#{'_join_mode' := parts_custom} = NodeDef, Parts) ->
    case maps:find(<<"property">>, NodeDef) of
        {ok, Prop} -> Prop;
        _ -> parts_default_property(Parts)
    end;
parts_property(_NodeDef, Parts) ->
    parts_default_property(Parts).

parts_default_property(Parts) ->
    maps:get(<<"property">>, Parts, <<"payload">>).

parts_index(Parts) ->
    maps:get(<<"index">>, Parts, 0).

parts_len(Parts) ->
    maps:get(<<"len">>, Parts, 1).

parts_count(Parts) ->
    maps:get(<<"count">>, Parts, undefined).

%%
%% Build and send the joined message once the group is complete.
complete_group(NodeDef, PartId, Group) ->
    Prop = maps:get(prop, Group),
    Len = maps:get(len, Group),
    First = maps:get(first, Group),

    Sorted = [V || {_, V, _} <- lists:keysort(1, maps:get(values, Group))],
    Payload = flatten_values(Sorted, Len),

    Msg2 = set_prop_value(Prop, Payload, First),
    Msg3 = delete_prop(<<"complete">>, restore_parts(Msg2)),

    [post_completed(NodeDef, M) || {_, _, M} <- lists:keysort(1, maps:get(values, Group))],

    send_msg_to_connected_nodes(NodeDef, Msg3),

    Inflight = maps:get('_join_inflight', NodeDef, #{}),
    maps:put('_join_inflight', maps:remove(PartId, Inflight), NodeDef).

%%
%% When the split node split each message into chunks of more than one value
%% (arraySplt > 1), each part payload is itself a list and needs to be
%% concatenated rather than nested.
flatten_values(Values, Len) when Len > 1 ->
    lists:append([to_list(V) || V <- Values]);
flatten_values(Values, _Len) ->
    Values.

to_list(V) when is_list(V) ->
    V;
to_list(V) ->
    [V].

%%
%% Restore any parts that existed before the split node pushed its own parts
%% onto a stack (see the split node), otherwise remove the parts attribute.
restore_parts(Msg) ->
    case get_prop({ok, <<"parts">>}, Msg) of
        {ok, Parts, _} when is_map(Parts) ->
            case maps:find(<<"parts">>, Parts) of
                {ok, Original} ->
                    maps:put(<<"parts">>, Original, Msg);
                error ->
                    delete_prop(<<"parts">>, Msg)
            end;
        _ ->
            Msg
    end.

%%
%% manual collection, unchanged behaviour: collect a configured number of
%% messages into an array.
%%
handle_incoming(NodeDef, Msg) ->
    case maps:get('_join_mode', NodeDef, unsupported) of
        auto ->
            handle_parts(NodeDef, Msg);
        parts_custom ->
            handle_parts(NodeDef, Msg);
        manual ->
            handle_manual(NodeDef, Msg);
        unsupported ->
            {NodeDef, dont_send_complete_msg}
    end.

%%
%%
handle_manual(NodeDef, Msg) ->
    case maps:find('_is_manually_collecting', NodeDef) of
        %%
        %% Handle a specific property
        %%
        {ok, {ok, 1, {ok, PropName}, Lst}} ->
            %% because these values are sent off to the complete node,
            %% need to keep a copy of the original message.
            Lst2 = [{retrieve_prop_value(PropName, Msg), Msg} | Lst],
            %% Need to reverse the order of the returned array - because
            %% we've been pushing onto the head and not the tail.
            Msg2 = maps:put(
                <<"payload">>,
                [V || {V, _} <- lists:reverse(Lst2)],
                Msg
            ),

            %% now that we are ready to send out our message, we are completed
            %% with the message that make up that message (!!) so those
            %% messages should be sent to a complete node - if there is one
            %% See this post for details:
            %%   https://discourse.nodered.org/t/complete-node-msg-before-or-after-computation/96648/5
            [post_completed(NodeDef, M) || {_, M} <- lists:reverse(Lst2)],

            send_msg_to_connected_nodes(NodeDef, Msg2),

            {ok, Count} = maps:find(<<"count">>, NodeDef),
            {ok, Cnt} = convert_to_int(Count),
            NodeDef2 = maps:put(
                '_is_manually_collecting',
                {ok, Cnt, {ok, PropName}, []},
                NodeDef
            ),
            {NodeDef2, dont_send_complete_msg};
        {ok, {ok, Cnt, {ok, PropName}, Lst}} ->
            NodeDef2 = maps:put(
                '_is_manually_collecting',
                {ok, Cnt - 1, {ok, PropName}, [
                    {retrieve_prop_value(PropName, Msg), Msg} | Lst
                ]},
                NodeDef
            ),

            %% dont_send is an message to the post_completed callback
            %% to ignore this msg. This is becuase the join node didn't
            %% send anything - yet.
            {NodeDef2, dont_send_complete_msg};
        %%
        %% Handle the entire message object
        %%
        {ok, {ok, 1, {entire_msg}, Lst}} ->
            Lst2 = [Msg | Lst],

            %% Need to reverse the order of the returned array - because
            %% we've been pushing onto the head and not the tail.
            Msg2 = maps:put(<<"payload">>, lists:reverse(Lst2), Msg),

            %% now that we are ready to send out our message, we are completed
            %% with the message that make up that message (!!) so those
            %% messages should be sent to a complete node - if there is one
            %% See this post for details:
            %%   https://discourse.nodered.org/t/complete-node-msg-before-or-after-computation/96648/5
            [post_completed(NodeDef, M) || M <- lists:reverse(Lst2)],

            send_msg_to_connected_nodes(NodeDef, Msg2),

            {ok, Count} = maps:find(<<"count">>, NodeDef),
            {ok, Cnt} = convert_to_int(Count),

            NodeDef2 = maps:put(
                '_is_manually_collecting',
                {ok, Cnt, {entire_msg}, []},
                NodeDef
            ),
            {NodeDef2, dont_send_complete_msg};
        {ok, {ok, Cnt, {entire_msg}, Lst}} ->
            NodeDef2 = maps:put(
                '_is_manually_collecting',
                {ok, Cnt - 1, {entire_msg}, [Msg | Lst]},
                NodeDef
            ),

            %% dont_send is an message to the post_completed callback
            %% to ignore this msg. This is becuase the join node didn't
            %% send anything - yet.
            {NodeDef2, dont_send_complete_msg};
        _ ->
            {NodeDef, dont_send_complete_msg}
    end.

%%
%%
handle_msg({incoming, Msg}, NodeDef) ->
    {NodeDef2, Msg2} = handle_incoming(NodeDef, Msg),
    {handled, NodeDef2, Msg2};
handle_msg(_, NodeDef) ->
    {unhandled, NodeDef}.
