-module(function_node_signature_test).
-include_lib("eunit/include/eunit.hrl").

-define(WS_NAME, node_pid_function).

valid_signature_test() ->
    NodeDef = setup(),
    Message = build_payload(<<"Hello">>, ?WS_NAME),
    {ok, Pid} = ered_node_function:start(NodeDef, self()),
    gen_server:cast(Pid, {incoming, Message}),

    receive
        {success, Msg} ->
            ?assertEqual(Message, Msg)
    after 5000 ->
        ?assert(false)
    end.

invalid_signature_test() ->
    NodeDef = setup(),
    % change the function code after set the signature
    NewNodeDef = maps:put(<<"func">>, <<"error">>, NodeDef),
    Message = build_payload(<<"Hello">>, ?WS_NAME),
    {ok, Pid} = ered_node_function:start(NewNodeDef, self()),
    gen_server:cast(Pid, {incoming, Message}),

    receive
        {error, Msg} ->
            ?assertEqual(<<"signature mismatch">>, Msg)
    after 5000 ->
        ?assert(false)
    end.

missing_secret_test() ->
    NodeDef = setup(),
    config_utils:remove_config(function_node_secret),
    Message = build_payload(<<"Hello">>, ?WS_NAME),
    {ok, Pid} = ered_node_function:start(NodeDef, self()),
    gen_server:cast(Pid, {incoming, Message}),

    receive
        {error, Msg} ->
            ?assertEqual(<<"no signature secret">>, Msg)
    after 5000 ->
        ?assert(false)
    end.

missing_signature_setting_test() ->
    NodeDef = setup(),
    NewNodeDef = maps:remove(<<"signature">>, NodeDef),

    Message = build_payload(<<"Hello">>, ?WS_NAME),
    {ok, Pid} = ered_node_function:start(NewNodeDef, self()),
    gen_server:cast(Pid, {incoming, Message}),

    receive
        {error, Msg} ->
            ?assertEqual(<<"signature missing">>, Msg)
    after 5000 ->
        ?assert(false)
    end.

setup() ->
    config_utils:load_config(),
    %% Bring up every service the function node relies on (message exchange,
    %% node registry, ...). Starting only a hand-picked subset meant completed
    %% messages were never routed back and the test timed out.
    ensure_services_started(),
    %% The function body must return a message (or undefined/a list of
    %% messages). "<<\"ok\">>" was rejected as an "unacceptable response",
    %% so the node never reported success and the test timed out.
    Code = <<"Msg">>,
    Secret = config_utils:get_config(function_node_secret),
    %% verify_signature/2 compares the stored value against
    %% base64:encode(crypto:mac(...)), so the signature must be base64 encoded.
    Signature = base64:encode(crypto:mac(hmac, sha256, Secret, Code)),
    prepare(Code, Signature).

ensure_services_started() ->
    case whereis(erlang_red_sup) of
        undefined ->
            case erlang_red_sup:start_link() of
                {ok, SupPid} ->
                    unlink(SupPid),
                    ok;
                {error, {already_started, _}} ->
                    ok;
                _ ->
                    ok
            end;
        _ ->
            ok
    end.

prepare(Code, Signature) ->
    FlowId = "flowId",
    NodeId = "nodeId",
    WsName = ?WS_NAME,

    NodeDef = build_node_def(FlowId, NodeId, WsName, Code, Signature),
    node_result_message_handler:start_link(NodeDef, self()),
    NodeDef.


build_payload(Content, WsName) ->
    #{<<"payload">> => Content, '_ws' => WsName}.

build_node_def(FlowId, NodeId, WsName, Code, Signature) ->
    #{<<"type">> => <<"function">>,
        <<"func">> => Code,
        <<"signature">> => Signature,
        '_node_pid_' => WsName,
        '_mc_incoming' => 0,
        <<"wires">> => [],
        <<"z">> => FlowId,
        <<"id">> => NodeId}.
