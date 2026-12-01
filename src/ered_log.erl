-module(ered_log).

-export([safe_format/2]).

%%
%% Logging that must never take a process down. In particular, terminate/2
%% callbacks run after a process has crashed or its group leader may already
%% have gone away. A plain io:format/2 in that situation raises
%% {io, terminated} and turns an orderly shutdown into a cascading crash.
%% safe_format/2 swallows such errors.
%%
-spec safe_format(io:format(), [term()]) -> ok.
safe_format(Format, Args) ->
    try
        io:format(Format, Args)
    catch
        _:_ ->
            ok
    end.
