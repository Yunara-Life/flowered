-module(flow_file_test).

-include_lib("eunit/include/eunit.hrl").

-export([not_happen_loop/2]).
-export([websocket_faker/1]).

stop_all_pids([]) ->
    ok;
stop_all_pids([Pid | Pids]) when Pid =:= false ->
    stop_all_pids(Pids);
stop_all_pids([Pid | Pids]) ->
    (is_process_alive(Pid) =/= false) andalso (Pid ! {stop, none}),
    stop_all_pids(Pids).

%%
%% Node-RED frontend has a "create test case" that allows exporting of flows
%% to become cases. This test goes through and tests all off them.
%%

ensure_error_store_is_started(TabErrColl, TestName) ->
    case ered_error_store:start_link() of
        {error, {already_started, ErrorStorePid}} ->
            Pid = spawn(?MODULE, not_happen_loop, [TestName, ErrorStorePid]),
            register(TabErrColl, Pid),
            TabErrColl;
        {ok, ErrorStorePid} ->
            Pid = spawn(?MODULE, not_happen_loop, [TestName, ErrorStorePid]),
            register(TabErrColl, Pid),
            TabErrColl;
        _ ->
            error
    end.

websocket_faker(WsName) ->
    receive
        stop ->
            ok;
        {debug, Data, normal} ->
            ered_ws_event_exchange:debug_msg({ok, WsName}, normal, Data),
            websocket_faker(WsName);
        {debug, Data, notice} ->
            ered_ws_event_exchange:debug_msg({ok, WsName}, notice, Data),
            websocket_faker(WsName);
        {debug, Data, warning} ->
            ered_ws_event_exchange:debug_msg({ok, WsName}, warning, Data),
            websocket_faker(WsName);
        {debug, Data, error} ->
            ered_ws_event_exchange:debug_msg({ok, WsName}, error, Data),
            websocket_faker(WsName);
        {status, NodeId, T, C, S} ->
            ered_ws_event_exchange:node_status({ok, WsName}, NodeId, T, C, S),
            websocket_faker(WsName);
        {status, _NodeId, clear} ->
            websocket_faker(WsName);
        Unknown ->
            io:format("WS faker got unknown msg: ~p~n", [Unknown]),
            websocket_faker(WsName)
    end.

ensure_websocket_listener_is_running(WsName) ->
    ered_ws_event_exchange:start(),

    case whereis(WsName) of
        undefined ->
            Pid = spawn(?MODULE, websocket_faker, [WsName]),
            register(WsName, Pid);
        _ ->
            is_running_ignore
    end.

%% Define this because the ErrorStorePid cannot be registered under a new
%% name. The point is that each error node in a flow sends its errors
%% to a specific error collector called "error_collector_<tabid>" (see
%% ered_nodes:tabid_to_error_collector/1 for details).
%%
%% This allows tests to be run in parallel and errors are separated out
%% by their flow ids
%%
%% The error store is required because the spawn isn't a gen_server, i.e.,
%% I haven't found a way to get the data back from the error collector
%% service ...
start_this_should_not_happen_service(TabId, TestName) ->
    TabErrColl = ered_nodes:tabid_to_error_collector(TabId),

    case whereis(TabErrColl) of
        undefined ->
            error;
        _ ->
            TabErrColl ! stop,
            unregister(TabErrColl)
    end,
    ensure_error_store_is_started(TabErrColl, TestName).

not_happen_loop(TestName, ErrorStorePid) ->
    receive
        stop ->
            ok;
        {it_happened, {NodeId, TabId}, Arg} ->
            Str = io_lib:format("~s in ~s\n", [Arg, TestName]),
            %% io:format(list_to_binary(Str)),
            ErrorStorePid ! {store_msg, {NodeId, TabId, list_to_binary(Str)}},
            not_happen_loop(TestName, ErrorStorePid);
        _ ->
            not_happen_loop(TestName, ErrorStorePid)
    end.

create_test_for_flow_file([], Acc) ->
    Acc;
create_test_for_flow_file([FileName | MoreFileNames], Acc) ->
    Ary = ered_flows:parse_flow_file(FileName),
    {TabId, TestName} = ered_flows:append_tab_name_to_filename(Ary, FileName),

    TestFunc = fun() ->
        run_flow_isolated(Ary, TabId, TestName)
    end,

    %% So the timeout value here is 30 seconds. This is the upper limit
    %% that eunit will wait, if the test exits early, then eunit does not
    %% wait for thirty seconds in total. So this could also be a day and
    %% half, it makes no difference.

    %% TODO should really move away from Eunit, it does not support
    %% TODO pending or skipping test cases, so this hack solution.
    case ered_flows:is_test_case_pending(Ary) of
        true ->
            TestCase = {
                list_to_binary(color:yellow(TestName)),
                {timeout, 5, fun() ->
                    ?debugMsg(
                        color:yellow(io_lib:format("PENDING ~s", [TestName]))
                    )
                end}
            };
        false ->
            case ered_flows:ignore_as_eunit_test(Ary) of
                true ->
                    TestCase = {
                        list_to_binary(color:cyan(TestName)),
                        {timeout, 5, fun() ->
                            ?debugMsg(
                                color:cyan(
                                    io_lib:format("IGNORED ~s", [TestName])
                                )
                            )
                        end}
                    };
                false ->
                    TestCase = {
                        list_to_binary(color:yellow(TestName)),
                        {timeout, 300000, fun() -> TestFunc() end}
                    }
            end
    end,

    create_test_for_flow_file(
        MoreFileNames,
        [
            TestCase | Acc
        ]
    ).

foreach_testflow_test_() ->
    %% Start the full application supervisor so that every service a flow can
    %% reference (config/csv/error stores, tcp manager, websocket exchange,
    %% message exchange, msg tracer, erlmodule exchange, ...) exists. Starting
    %% only a hand-picked subset caused node start-up to crash with `noproc`.
    ensure_services_started(),

    {_Cnt, FileNames} = filelib:fold_files(
        io_lib:format("~s/testflows", [code:priv_dir(flowered)]),
        "flows.json",
        true,
        fun(Fname, Acc) ->
            {element(1, Acc) + 1, [Fname | element(2, Acc)]}
        end,

        {0, []}
    ),

    FileNames2 =
        case os:getenv("FLOW_FILTER") of
            false ->
                FileNames;
            F ->
                [Fn || Fn <- FileNames, string:find(Fn, F) =/= nomatch]
        end,
    TestList = create_test_for_flow_file(FileNames2, []),

    %% Each flow runs inside its own isolated worker process (see
    %% run_flow_isolated/3) so a crashing node cannot abort the whole run, and
    %% a semaphore (MAX_CONCURRENT_FLOWS) caps how many run at the same time.
    {inparallel, TestList}.

%%
%% Make sure all the background services that flows may depend on are running.
%% Prefer the full application supervisor; fall back to starting the
%% individual services if the supervisor cannot be started (for example when
%% eunit is invoked in a context where the supervisor is already up).
%%
%% Maximum number of flows that run at the same time. Each flow spends most of
%% its time waiting (compute_timeout), so running several concurrently gives a
%% large speed-up while the semaphore keeps the machine from being swamped.
-define(MAX_CONCURRENT_FLOWS, 8).
-define(FLOW_SEM, flow_file_test_sem).

ensure_semaphore() ->
    case ets:info(?FLOW_SEM, size) of
        undefined ->
            Owner = spawn(fun sem_owner/0),
            Owner ! {create, self()},
            receive
                sem_ready -> ok
            after 5000 -> ok
            end;
        _ ->
            ok
    end.

sem_owner() ->
    _Tid = ets:new(?FLOW_SEM, [named_table, public, set]),
    ets:insert(?FLOW_SEM, {count, 0}),
    From =
        receive
            {create, P} -> P
        end,
    From ! sem_ready,
    sem_owner_loop().

sem_owner_loop() ->
    receive
        stop -> ok
    end.

acquire_slot() ->
    case ets:update_counter(?FLOW_SEM, count, {2, 1}) of
        N when N =< ?MAX_CONCURRENT_FLOWS ->
            ok;
        _ ->
            %% over the limit, give the slot back and wait a little.
            ets:update_counter(?FLOW_SEM, count, {2, -1}),
            timer:sleep(50),
            acquire_slot()
    end.

release_slot() ->
    catch ets:update_counter(?FLOW_SEM, count, {2, -1}),
    ok.

ensure_services_started() ->
    ensure_semaphore(),
    %% Load application config (notably flowered/function_node_secret). The
    %% function node refuses to run signed code without a secret, so without
    %% this every function node fails with "no signature secret".
    catch config_utils:load_config(),
    case whereis(erlang_red_sup) of
        undefined ->
            case erlang_red_sup:start_link() of
                {ok, SupPid} ->
                    %% start_link/0 links the supervisor to the eunit process;
                    %% cut that link so eunit finishing or aborting does not
                    %% tear the supervisor (and all services) down.
                    unlink(SupPid),
                    ok;
                {error, {already_started, _}} ->
                    ok;
                _ ->
                    start_individual_services()
            end;
        _ ->
            ok
    end,
    %% The websocket exchange drives assert status/debug nodes; make sure it is
    %% up regardless of how the services were started.
    case whereis(ered_ws_event_exchange) of
        undefined ->
            ered_ws_event_exchange:start();
        _ ->
            ok
    end,
    %% A single, long lived faker receives the websocket events produced by the
    %% flows and forwards them into the websocket exchange.
    ensure_websocket_listener_is_running(eunit_test),
    ok.

start_individual_services() ->
    catch pg:start_link(),
    catch ered_config_store:start(),
    catch ered_csv_parser_store:start(),
    catch ered_error_store:start_link(),
    catch ered_msgtracer_manager:start_link(),
    catch ered_erlmodule_exchange:start_link(),
    catch ered_tcp_manager:start_link(),
    ok.

%%
%% Run one flow inside a dedicated, monitored worker process that traps exits
%% and has its own throw-away group leader. That way a crash while a node is
%% terminating (or anything writing to a half-dead io device) cannot bring the
%% eunit worker down. The worker reports back the errors stored for the flow
%% and the parent turns that into a normal eunit assertion.
%%
run_flow_isolated(Ary, TabId, TestName) ->
    %% throttle how many flows run at once; each flow mostly waits, so a bit of
    %% parallelism cuts the runtime dramatically without overloading the node.
    acquire_slot(),
    try
        run_flow_isolated_1(Ary, TabId, TestName)
    after
        release_slot()
    end.

run_flow_isolated_1(Ary, TabId, TestName) ->
    Parent = self(),
    {Pid, Ref} = spawn_monitor(fun() ->
        run_flow_worker(Ary, TabId, TestName, Parent)
    end),

    %% upper bound - compute_timeout is per flow plus a little slack; the
    %% eunit-level timeout also guards this, but we clean up explicitly.
    WaitMs = ered_flows:compute_timeout(Ary) + 15000,
    receive
        {flow_result, Pid, Errors} ->
            erlang:demonitor(Ref, [flush]),
            ?assertEqual([], Errors);
        {'DOWN', Ref, process, Pid, Reason} ->
            ?assert(false, io_lib:format("flow worker crashed: ~p", [Reason]))
    after WaitMs ->
        exit(Pid, kill),
        receive {'DOWN', Ref, process, Pid, _} -> ok after 1000 -> ok end,
        ?assert(false, "flow timed out")
    end.

run_flow_worker(Ary, TabId, TestName, Parent) ->
    process_flag(trap_exit, true),
    GroupLeader = start_null_io(),
    group_leader(GroupLeader, self()),

    ErCo = start_this_should_not_happen_service(TabId, TestName),
    ered_error_store:reset_errors(TabId),

    %% Websocket name becomes 'eunit_test'. This is picked up by the nodered
    %% module and directs it to send websocket data to the websocket exchange
    %% service instead. This makes assert status and assert debug nodes work.
    WsName = eunit_test,
    ensure_websocket_listener_is_running(WsName),

    Pids = ered_startup:create_pids_for_nodes(Ary, WsName),

    [
        ered_nodes:trigger_outgoing_messages(
            maps:get(<<"type">>, ND), maps:get(<<"id">>, ND), WsName
        )
     || ND <- Ary
    ],

    %% give the messages time to propagate through the test flow
    timer:sleep(ered_flows:compute_timeout(Ary)),

    %% stop all nodes.
    stop_all_pids(Pids),

    %% some asserts work on the stop notification, give'em time to generate
    %% their results.
    timer:sleep(543),
    ErCo ! stop,

    Parent ! {flow_result, self(), ered_error_store:get_errors(TabId)},
    ok.

start_null_io() ->
    spawn(fun() -> null_io_loop() end).

null_io_loop() ->
    receive
        {io_request, From, ReplyAs, _Req} ->
            From ! {io_reply, ReplyAs, ok},
            null_io_loop();
        _ ->
            null_io_loop()
    end.
