-module(node_type_to_module_test).

-include_lib("eunit/include/eunit.hrl").

%%
%% Node-RED injects a "global-config" node into the flow whenever a palette
%% (such as yunara's custom nodes) is used. This node is editor metadata and
%% has no runtime behaviour, so it must be mapped to the ignore node rather
%% than falling through to the noop node (which crashes deployment).
%%
global_config_is_ignored_test() ->
    ?assertEqual(
        ered_node_ignore, ered_startup:node_type_to_module(<<"global-config">>)
    ).

global_config_node_def_is_ignored_test() ->
    NodeDef = #{
        <<"id">> => <<"04a4ebde2503b809">>,
        <<"type">> => <<"global-config">>,
        <<"env">> => [],
        <<"modules">> => #{<<"@yunara/node-red-yunara">> => <<"0.1.0">>}
    },
    ?assertEqual(ered_node_ignore, ered_startup:node_type_to_module(NodeDef)).

other_ignored_types_still_ignored_test() ->
    ?assertEqual(
        ered_node_ignore, ered_startup:node_type_to_module(<<"comment">>)
    ),
    ?assertEqual(ered_node_ignore, ered_startup:node_type_to_module(<<"tab">>)),
    ?assertEqual(
        ered_node_ignore, ered_startup:node_type_to_module(<<"group">>)
    ).
