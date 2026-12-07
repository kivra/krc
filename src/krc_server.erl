%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% @doc K Riak Client.
%%% The K Riak Client adds a higher-level API and a connection pool to the
%%% official Riak protobuf client. KRC does not pretend to be a generic client
%%% library but rather the simplest thing which works for us - our setup is
%%% described below.
%%%
%%% We have a cluster of N machines. Each machine hosts two BEAM emulators, one
%%% runs our application server and the other runs a Riak server. The Riak
%%% servers form a Riak cluster.
%%% Load-balancers distribute incoming requests amongst those application
%%% servers which are currently up.
%%%
%%% Each application server runs one instance of the gen_server defined in this
%%% file (globally registered name). The KRC gen_server maintains a number of
%%% TCP/IP connections to the Riak node co-located on its machine (localhost).
%%%
%%% The message flow is depicted below.
%%%
%%%
%%% application    ------------------------------------
%%%                \        |
%%% krc_server     ---------+--------------------------
%%%                  \      |
%%% connection     ------------------------------------
%%%                    \   /
%%% riak_pb_socket ------------------------------------
%%%                      \/
%%% riak server    ------------------------------------
%%%
%%%
%%% The application makes a request to the krc_server, which the krc_server
%%% forwards to one of its free connection processes. A connection is free
%%% once it has finished connecting to Riak and is not handling a request.
%%% While no connection is free, requests wait in the krc_server's queue.
%%% Each connection talks to a riak_pb_socket process, which talks to the Riak
%%% server over TCP/IP.
%%%
%%% The failure modes are handled as follows:
%%%   - If an application process crashes, we drop any queued requests so as
%%%     not to send buffered write requests to the Riak server.
%%%   - If krc_server cannot reach its local Riak node, it crashes and the
%%%     application server goes down (this is mainly to avoid having to
%%%     maintain knowledge of the state of the Riak cluster locally, and may be
%%%     changed in a future release).
%%%   - The connection and riak_pb_socket processes are linked, so if either
%%%     dies, the other will be killed as well and the request the connection
%%%     is handling fails. krc_server does not retry it: after a disconnect
%%%     the caller gets {error, disconnected} and decides whether to retry.
%%%     After a riakc timeout, the connection is replaced too.
%%%   - If a connection dies while connecting, it holds no request, and the
%%%     krc_server replaces it after a short delay.
%%%
%%% Copyright 2013-2014 Kivra AB
%%% Copyright 2011-2013 Klarna AB
%%%
%%% Licensed under the Apache License, Version 2.0 (the "License");
%%% you may not use this file except in compliance with the License.
%%% You may obtain a copy of the License at
%%%
%%%     http://www.apache.org/licenses/LICENSE-2.0
%%%
%%% Unless required by applicable law or agreed to in writing, software
%%% distributed under the License is distributed on an "AS IS" BASIS,
%%% WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
%%% See the License for the specific language governing permissions and
%%% limitations under the License.
%%%
%%% @end
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%%%_* Module declaration ===============================================
-module(krc_server).
-behaviour(gen_server).

%%%_* Exports ==========================================================
%% krc_server API
-export([ start/1
        , start/2
        , start_link/1
        , start_link/2
        , stop/1
        , set_connection_ttl/2
        , expire_connections_once/1
        ]).

%% Riak API
-export([ delete/2
        , delete/3
        , get/3
        , get_bucket/2
        , get_index/4
        , get_index/5
        , get_index/6
        , list_keys/2
        , ping/2
        , put/2
        , put/3
        , set_bucket/3
        ]).

%% gen_server callbacks
-export([ code_change/3
        , handle_call/3
        , handle_cast/2
        , handle_info/2
        , init/1
        , terminate/2
        ]).

%% Internal exports
-export([ connection/3
        , opts/1
        , wopts/0
        ]).

-ifdef(TEST).
-export([log/2]). %logger handler for failed_setup_test/0
-endif.

%%%_* Includes =========================================================
-include("krc.hrl").
-include_lib("stdlib2/include/prelude.hrl").

%%%_* Macros ===========================================================
%% Make sure we time out internally before our clients time out.
-define(TIMEOUT,                 120000). %gen_server:call/3
-define(QUEUE_TIMEOUT,           60000).
-define(FAILURES,                100). %max number of worker failures to tolerate
-define(MAX_CONN_TTL_ADJUST_SEC, 30).
-define(RECONNECT_DELAY,         500). %ms before replacing a failed setup
%%%_* Code =============================================================
%%%_ * Types -----------------------------------------------------------
-type timestamp() :: integer().
-type conn_attr() :: #{ ttl_timestamp := timestamp()
                      , expire_once := boolean()
                      , random_seed := non_neg_integer()
                      }.
-record(s,
        { client     :: atom()             %krc_riak_client
        , ip         :: inet:ip_address()  %\ Riak
        , port       :: inet:port_number() %/ server
        , pids       :: #{pid() := conn_attr()} %Connections
        , connecting :: #{pid() := true}        %Connections still setting up
        , failures=0 :: non_neg_integer()  %Connection crash counter
        , free       :: [pid()]
        , busy=[]    :: [{pid(), term()}]
        , queue=queue:new()
        %% Determines how often a connection should be recreated
        %% If set to '0', connections are permanent.
        %% The use case for this is when riak is behind an LB and
        %% connections need to be drained in a node, e.g. for
        %% maintenance.
        , conn_ttl=0 ::  non_neg_integer()
        %% Counts pending expirations. Only has a meaning with expire once
        , expire_once_count=0 :: non_neg_integer()
        }).

-record(req,
        { from
        , ts          = throw('stamp')
        , req         = throw('req')
        }).

%%%_ * API -------------------------------------------------------------
delete(GS, O)                 -> call(GS, {delete,     [O]      }).
delete(GS, B, K)              -> call(GS, {delete,     [B, K]   }).
get(GS, B, K)                 -> call(GS, {get,        [B, K]   }).
get_bucket(GS, B)             -> call(GS, {get_bucket, [B]      }).
get_index(GS, B, I, K)        -> call(GS, {get_index,  [B, I, K]}).
get_index(GS, B, I, K, T)
           when is_integer(T) -> call(GS, {get_index,  [B, I, K], T}, T);
get_index(GS, B, I, L, U)     -> call(GS, {get_index,  [B, I, L, U]}).
get_index(GS, B, I, L, U, T)  -> call(GS, {get_index,  [B, I, L, U], T}, T).
list_keys(GS, B)              -> call(GS, {list_keys,  [B]}).
ping(GS, T)                   -> call(GS, {ping,       [], T}, T).
put(GS, O)                    -> call(GS, {put,        [O]      }).
put(GS, O, Opts)              -> call(GS, {putwo,      [O, Opts]}).
set_bucket(GS, B, P)          -> call(GS, {set_bucket, [B, P]}).

start(A)            -> gen_server:start(?MODULE, A, []).
start(Name, A)      -> gen_server:start({local, Name}, ?MODULE, A, []).
start_link(A)       -> gen_server:start_link(?MODULE, A, []).
start_link(Name, A) -> gen_server:start_link({local, Name}, ?MODULE, A, []).
stop(GS)            -> gen_server:call(GS, stop).

set_connection_ttl(GS, TTL)
  when is_integer(TTL) andalso TTL >= 0 -> gen_server:call(GS, {set_ttl, TTL}).

expire_connections_once(GS) ->
  gen_server:call(GS, expire_connections_once).

call(GS, Req)       -> call(GS, Req, ?TIMEOUT).
call(GS, Req, T)    -> gen_server:call(
                         GS, #req{ts=s2_time:stamp(),req=Req}, T).

%%%_ * gen_server callbacks --------------------------------------------
init(Args) ->
  process_flag(trap_exit, true),
  Client   = s2_env:get_arg(Args, ?APP, client,    krc_pb_client),
  IP       = s2_env:get_arg(Args, ?APP, riak_ip,   "127.0.0.1"),
  Port     = s2_env:get_arg(Args, ?APP, riak_port, 8087),
  PoolSize = s2_env:get_arg(Args, ?APP, pool_size, 5),
  ConnTTL  = s2_env:get_arg(Args, ?APP, conn_ttl, 0),
  Pids     = [connection_start(Client, IP, Port, self()) ||
               _ <- lists:seq(1, PoolSize)],
  {ok, #s{ client=Client, ip=IP, port=Port, pids=#{}, free=[]
         , connecting=maps:from_keys(Pids, true), conn_ttl=ConnTTL}}.

terminate(_, #s{}) -> ok.

code_change(_, S, _) -> {ok, S}.

handle_call(stop, _From, S) ->
  {stop, stopped, ok, S}; %workers linked
handle_call({set_ttl, TTL}, _From, #s{conn_ttl=OldTTL, pids=Pids} = S) ->
  {reply, ok, S#s{conn_ttl=TTL,pids=maybe_refresh_conn_timestamp(OldTTL, Pids)}};
handle_call(expire_connections_once, _From, #s{pids=Pids} = S) ->
  {reply, ok, S#s{pids=set_expire_once_flag(Pids),expire_once_count=length(list_pids(Pids))}};
handle_call(Req, From, #s{free=[]} = S) ->
  Queue = queue:in(Req#req{from=From}, S#s.queue),
  {noreply, telemetry_pool_event(S#s{queue=Queue})};
handle_call(Req0, From, #s{free=[Pid|Pids]} = S) ->
  ?hence(queue:is_empty(S#s.queue)),
  Req = Req0#req{from=From},
  Pid ! {handle, Req},
  Busy = [{Pid,Req}|S#s.busy],
  {noreply, telemetry_pool_event(S#s{free=Pids, busy=Busy})}.

handle_cast(_Msg, S) -> {stop, bad_cast, S}.

%% A connection that dies before it is set up holds no request, so nobody
%% is waiting for it: replace it after a short delay.
handle_info({'EXIT', Pid, Rsn}, #s{connecting=Conn, failures=N} = S)
  when is_map_key(Pid, Conn) ->
  telemetry_event(
    [process, error],
    #{pid => Pid, reason => Rsn, failure_count => N}
   ),
  case N > ?FAILURES of
    true ->
      ?critical("Krc EXIT ~p: ~p: too many failures", [Pid, Rsn]),
      {stop, failures, S};
    false ->
      ?warning("Riak connection setup failed: ~p, reconnecting", [Rsn]),
      _ = erlang:send_after(?RECONNECT_DELAY, self(), reconnect),
      {noreply, telemetry_pool_event(
                  S#s{connecting=maps:remove(Pid, Conn), failures=N+1})}
  end;
handle_info(reconnect, S) ->
  {noreply, telemetry_pool_event(S#s{connecting=add_connection(S)})};
handle_info({connected, Pid}, #s{connecting=Conn, pids=Pids} = S) ->
  ?hence(is_map_key(Pid, Conn)),
  {Free, Busy, Queue} = next_task(S#s.free ++ [Pid], S#s.busy, S#s.queue),
  {noreply, telemetry_pool_event(
              S#s{ connecting = maps:remove(Pid, Conn)
                 , pids       = maps:put(Pid, conn_attrs(), Pids)
                 , free       = Free
                 , busy       = Busy
                 , queue      = Queue})};
%% The connection lost Riak (disconnect or riakc timeout): it exits itself
%% after replying, or is killed by the link when riakc stops. It is replaced,
%% and the request is not retried: the caller gets the error and decides
%% whether to retry. A retry here could re-send a write that reached Riak,
%% with a stale vector clock.

%% TODO: Since we don't have a limit on how many times a worker can
%% reconnect we rely on that Riak is sensible here and don't disconnect us
%% right away. This should possibly be replaced with a counter that can tell
%% us how many disconnects we have had the last X minutes.
handle_info({'EXIT', Pid, Rsn}, #s{pids=Pids} = S)
  when Rsn =:= disconnected;
       Rsn =:= {shutdown, disconnected};
       Rsn =:= {shutdown, timeout} ->
  ?hence(lists:member(Pid, list_pids(Pids))),
  ?info("Reconnecting worker ~p after ~p", [Pid, Rsn]),
  Busy =
    case lists:keytake(Pid, 1, S#s.busy) of
      {value, {Pid, #req{from=From}}, Busy0} ->
        %% In case the connection died before it could reply.
        Reason = case Rsn of {shutdown, R} -> R; R -> R end,
        gen_server:reply(From, {error, Reason}),
        Busy0;
      false ->
        S#s.busy
    end,
  {noreply, telemetry_pool_event(
              S#s{ pids       = remove_pid(Pids, Pid)
                 , connecting = add_connection(S)
                 , free       = S#s.free -- [Pid]
                 , busy       = Busy})};
handle_info({'EXIT', Pid, Rsn}, #s{failures=N} = S) when N > ?FAILURES ->
  %% We assume that the system is restarted occasionally anyway (for upgrades
  %% and such), so we don't bother resetting the counter.
  ?critical("Krc EXIT ~p: ~p: too many failures", [Pid, Rsn]),
  telemetry_event(
    [process, error],
    #{pid => Pid, reason => Rsn, failure_count => N}
   ),
  {stop, failures, S};
handle_info({'EXIT', Pid, {shutdown, expired}},
            #s{pids=Pids, expire_once_count=ExpCount} = S) ->
  ?hence(lists:member(Pid, list_pids(Pids))),
  ?debug("Krc EXIT ~p: expired connection", [Pid]),
  telemetry_event([connection, expired], #{pid => Pid}),

  %% Renew the connection
  NewExpCount = update_expire_once_count(S#s.conn_ttl, ExpCount),
  {noreply, telemetry_pool_event(
              S#s{ pids       = remove_pid(Pids, Pid)
                 , connecting = add_connection(S)
                 , free       = S#s.free -- [Pid]
                 , expire_once_count = NewExpCount
                 })};
handle_info({'EXIT', Pid, Rsn}, #s{failures=N, pids=Pids} = S) ->
  ?hence(lists:member(Pid, list_pids(Pids))),
  ?error("Krc EXIT ~p: ~p", [Pid, Rsn]),
  telemetry_event(
    [process, error],
    #{pid => Pid, reason => Rsn, failure_count => N}
   ),
  Busy1 =
    case lists:keytake(Pid, 1, S#s.busy) of
      {value, {Pid, #req{from=From}}, Busy0} ->
        gen_server:reply(From, {error, Rsn}),
        Busy0;
      false ->
        S#s.busy
    end,
  %% Count flagged processes as the closed connection could be expired or not.
  ExpCount = to_expire_count(Pids, S#s.expire_once_count),
  {noreply, telemetry_pool_event(
              S#s{ pids       = remove_pid(Pids, Pid)
                 , connecting = add_connection(S)
                 , free       = S#s.free -- [Pid]
                 , busy       = Busy1
                 , failures   = N+1
                 , expire_once_count = ExpCount
                 })};

handle_info({free, Pid}, #s{pids=Pids, conn_ttl=ConnTTL} = S) ->
  ?hence(lists:member(Pid, list_pids(Pids))),
  %% Take it out of the busy list no matter the next step
  {value, {Pid, #req{}}, Busy0} = lists:keytake(Pid, 1, S#s.busy),

  case should_expire_conn(ConnTTL, Pid, Pids) of
    true ->
      Pid ! expire,
      {noreply, S#s{busy = Busy0}};
    false ->
      {Free, Busy, Queue} = next_task(S#s.free ++ [Pid], Busy0, S#s.queue),
      {noreply, telemetry_pool_event(S#s{ free  = Free
                                        , busy  = Busy
                                        , queue = Queue})}
  end;
handle_info(Msg, S) ->
  ?warning("~p", [Msg]),
  {noreply, S}.

%%%_ * Internals -------------------------------------------------------
next_task([Pid|Free]=Free0, Busy, Queue0) ->
  case queue:out(Queue0) of
    {{value, Req}, Queue} ->
      Pid ! {handle, Req},
      {Free, [{Pid,Req}|Busy], Queue};
    {empty, Queue0} ->
      {Free0, Busy, Queue0}
  end.

add_connection(#s{client=Client, ip=IP, port=Port, connecting=Conn}) ->
  maps:put(connection_start(Client, IP, Port, self()), true, Conn).

%%%_  * pids data  ----------------------------------------------------
init_pids(Pids) ->
  lists:foldl(
    fun(Pid, Map) -> maps:put(Pid, conn_attrs(), Map) end,
    #{},
    Pids).

conn_attrs() ->
  conn_attrs(false).

conn_attrs(ExpireOnce) ->
  #{ ttl_timestamp => os:system_time(second)
   , expire_once => ExpireOnce
   , random_seed => rand:uniform(?MAX_CONN_TTL_ADJUST_SEC)
   }.

list_pids(PidsMap) ->
  maps:keys(PidsMap).

remove_pid(PidsMap, Pid) ->
  maps:remove(Pid, PidsMap).

should_expire_conn(ConnTTL, Pid, PidsMap) ->
  #{ ttl_timestamp := TTL
   , expire_once := ExpireOnce
   , random_seed := Seed } = maps:get(Pid, PidsMap),
  ConnAge = os:system_time(second) - TTL,
  %% A random number is substracted to the timestamp to avoid connections
  %% being expired at the same time
  AdjustedConnAge = ConnAge - Seed,

  should_expire_once(ConnTTL, ExpireOnce, Seed, ConnAge) orelse
    should_expire_conn_ttl(ConnTTL, AdjustedConnAge).

%% A connection should get expired due to 'expire_once' flag if:
%% - Connection TTL is not set (this means connection TTL has priority)
%% - Expire flag is set
%% - Connection age is equal to the connection random seed (adds randomization)
should_expire_once(0, true, Seed, ConnAge) ->
  ConnAge > Seed;
should_expire_once(_ConnTTL, _ExpireOnce, _Seed, _ConnAge) ->
  false.

%% A connection should get expired due to TTL expiration if:
%% - Connection TTL is set to an integer bigger than 0 (0 means disabled)
%% - The age of the connection is bigger than the provided TTL
should_expire_conn_ttl(ConnTTL, ConnAge) when is_integer(ConnTTL) andalso ConnTTL > 0 ->
  ConnAge > ConnTTL;
should_expire_conn_ttl(_ConnTTL, _ConnAge) ->
  false.

%% Refresh the pids TTL if the TTL was previously disabled.
maybe_refresh_conn_timestamp(OldTTL, Pids) when is_integer(OldTTL) andalso OldTTL > 0 ->
  Pids;
maybe_refresh_conn_timestamp(_OldTTL, Pids) ->
  init_pids(maps:keys(Pids)).

%% Sets the flag and resets the TTL timestamp
set_expire_once_flag(Pids) ->
  lists:foldl(
    fun(Pid, Map) -> maps:put(Pid, conn_attrs(true), Map) end,
    #{},
    maps:keys(Pids)).

%% Update count only when connection TTL is not set
update_expire_once_count(_ConnTTL, 0) -> 0;
update_expire_once_count(0, ExpCount) -> ExpCount - 1;
update_expire_once_count(_ConnTTL, ExpCount) -> ExpCount.

%% No need to count if no expiration was pending
to_expire_count(_PidsMap, 0) -> 0;
to_expire_count(PidsMap, _PrevCount) ->
  lists:foldl(
    fun(#{expire_once := true}, C) -> C + 1;
       (_, C) -> C
    end,
    0,
    maps:values(PidsMap)
   ).

%%%_  * Connections ----------------------------------------------------
connection_start(Client, IP, Port, Daddy) ->
  proc_lib:spawn_link(?thunk(
    case Client:start_link(IP, Port, copts()) of
      {ok, Pid} ->
        telemetry_event([connection, start], #{pid => Pid}),
        Daddy ! {connected, self()},
        connection(Client, Pid, Daddy);
      {error, Rsn} ->
        %% A shutdown reason, so proc_lib writes no crash report: a failed
        %% setup is expected, and krc_server logs it and reconnects.
        exit({shutdown, Rsn})
    end)).

connection(Client, Pid, Daddy) ->
  Event = [request, stop],
  Metadata = #{pid => Pid, client => Client, daddy => Daddy},
  receive
    {handle, #req{ts=TS, req=Req, from={Caller, _}=From}} ->
      case {s2_procs:is_up(Caller), time_left(TS)>0} of
        {true, true} ->
          case ?lift(do(Client, Pid, Req)) of
            {error, disconnected} = Err ->
              ?error("disconnected", []),
              telemetry_event(Event, maps:merge(Metadata, #{result => error, error => disconnected})),
              gen_server:reply(From, Err),
              exit({shutdown, disconnected});
            {error, timeout} = Err ->
              ?error("timeout", []),
              telemetry_event(Event, maps:merge(Metadata, #{result => error, error => timeout})),
              gen_server:reply(From, Err),
              %% copts/0 sets auto_reconnect to false, so riakc stops after a
              %% request timeout and the link then kills this connection.
              %% Exit now, so it's not handed a request before that.
              exit({shutdown, timeout});
            {error, notfound} = Err ->
              ?debug("notfound", []),
              telemetry_event(Event, maps:merge(Metadata, #{result => error, error => notfound})),
              gen_server:reply(From, Err);
            {error, <<"modified">>} = Err ->
              ?debug("modified", []),
              telemetry_event(Event, maps:merge(Metadata, #{result => error, error => modified})),
              gen_server:reply(From, Err);
            {error, Rsn} = Err ->
              ?error("error: ~p", [Rsn]),
              telemetry_event(Event, maps:merge(Metadata, #{result => error, error => Rsn})),
              gen_server:reply(From, Err);
            {ok, ok} ->
              telemetry_event(Event, maps:put(result, ok, Metadata)),
              gen_server:reply(From, ok);
            {ok, _} = Ok ->
              telemetry_event(Event, maps:put(result, ok, Metadata)),
              gen_server:reply(From, Ok)
          end;
        {false, _} ->
          ?info("dropping request ~p from ~p: DOWN", [Req, Caller]),
          telemetry_event(Event, maps:merge(Metadata, #{result => error, error => dropped}));
        {_, false} ->
          ?info("dropping request ~p from ~p: out of time", [Req, Caller]),
          telemetry_event(Event, maps:merge(Metadata, #{result => error, error => out_of_time})),
          gen_server:reply(From, {error, timeout})
      end,
      Daddy ! {free, self()};
    expire ->
      Client:stop(Pid),
      telemetry_event([connection, stop], #{pid => Pid}),
      exit({shutdown, expired});
    Msg ->
      ?warning("~p", [Msg])
  end,
  ?MODULE:connection(Client, Pid, Daddy).

time_left(T0) ->
  T1        = s2_time:stamp(),
  ElapsedMs = (T1 - T0) / 1000,
  lists:max([?QUEUE_TIMEOUT - ElapsedMs, 0]).

-spec do(atom(), pid(), {atom(), [_]}) -> 'maybe'(_, _).
do(Client, Pid, {F, A}) ->
    do(Client, Pid, {F, A}, ?CALL_TIMEOUT);
do(Client, Pid, {F, A, T}) ->
    do(Client, Pid, {F, A}, T).

do(Client, Pid, {F, A}, T) ->
  Args = [Pid] ++ A ++ opts(F) ++ [T],
  ?debug("apply(~p, ~p, ~p)", [Client, F, Args]),
  apply(Client, F, Args).

opts(delete)    -> [dopts()];
opts(get)       -> [ropts()];
opts(get_bucket)-> [];
opts(get_index) -> [];
opts(list_keys) -> [];
opts(ping)      -> [];
opts(put)       -> [wopts()];
opts(putwo)     -> [];
opts(set_bucket)-> [].

%%%_  * Config ---------------------------------------------------------
%% Our app.config sets:
%%   n_val           : 3
%%   allow_mult      : true
%%   last_write_wins : false

%% Connections
copts() ->
  [ {auto_reconnect,  false}         %exit on TCP/IP error
  ] ++ sopts().

%% Security options
sopts() ->
  RiakSecurityEnabled = application:get_env(?APP, riak_security_enabled, false),
  RiakUser = application:get_env(?APP, riak_user, undefined),
  RiakPass = application:get_env(?APP, riak_pass, ""),
  CACert = application:get_env(?APP, riak_cacertfile, undefined),
  SSLOpts = application:get_env(?APP, riak_ssl_opts, []),

  %% Only used when using certificate-based authentication
  RiakCertFile = application:get_env(?APP, riak_certfile, undefined),
  RiakKeyFile = application:get_env(?APP, riak_keyfile, undefined),

  RiakCerts =
    case RiakCertFile =/= undefined andalso RiakKeyFile =/= undefined of
      true -> [{certfile, RiakCertFile}, {keyfile, RiakKeyFile}];
      false -> []
    end,

  %% User and CA certificate are the minimum required opts for security to work
  case RiakSecurityEnabled andalso RiakUser =/= undefined andalso CACert =/= undefined of
    true ->
      [ {credentials, RiakUser, RiakPass}
      , {cacertfile, CACert}
      , {ssl_opts, SSLOpts}
      | RiakCerts ];
    false ->
      []
  end.

%% Reads
ropts() ->
  [ {r,               quorum}        %\ Majority
  , {pr,              1}             %/ reads
  , {basic_quorum,    false}
  , {notfound_ok,     true}
  ].

%% Writes
wopts() ->
  [ {w,               quorum}        %\  Majority
  , {pw,              1}             % } disk
  , {dw,              quorum}        %/  writes
  ].

%% Deletes
dopts() ->
  [ {r,               quorum}        %\
  , {pr,              1}             % \
  , {rw,              quorum}        %  \ Majority
  , {w,               quorum}        %  / deletes
  , {pw,              1}             % /
  , {dw,              quorum}        %/
  ].

%% Emits the pool stats event and returns S unchanged.
%% Never update the state here: callers wrap their new state in this call.
telemetry_pool_event(#s{ free=Free, busy=Busy, queue=Queue
                        , connecting=Connecting, expire_once_count=ExpOnceCount
                        } = S) ->
  telemetry_event(
    [pool, stats],
    #{ free => length(Free)
     , busy => length(Busy)
     , queue_size => queue:len(Queue)
     , connecting => map_size(Connecting)
     , to_expire => ExpOnceCount}
   ),
  S.

telemetry_event(Event, Data) ->
  telemetry:execute(
    [?MODULE | Event],
    #{monotonic_time => erlang:monotonic_time(), system_time => erlang:system_time()},
    Data
   ).

%%%_* Tests ============================================================
-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

%% Test cases.
basic_test() ->
  krc_test:with_mock(?thunk(
    krc_test:spawn_sync(1000, ?thunk(
      Obj       = put_req(),
      {ok, Obj} = get_req())))).

client_down_test() ->
  krc_test:with_mock([{pool_size, 1}], ?thunk(
    krc_mock_client:lag(10),
    Pids = krc_test:spawn_async(10, ?thunk(put_req())), %Fill queue
    [P]  = krc_test:spawn_async(?thunk(timer:sleep(10), put_req())),
    timer:sleep(20),
    s2_procs:kill(P, [unlink]), %\ Request
    krc_test:sync(Pids))).      %/ dropped


out_of_time_test_() ->
  {timeout, 120,
   ?thunk(
      krc_test:with_mock([{pool_size, 1}], ?thunk(
      krc_mock_client:lag(?QUEUE_TIMEOUT - 1000),
      krc_test:spawn_async(?thunk({error, notfound} = get_req())),
      krc_test:spawn_async(?thunk({error, notfound} = get_req())),
      krc_test:spawn_sync(?thunk({error, timeout} = get_req()))))
     )}.

timeout_test_() ->
  {timeout, 120,
   ?thunk(
      krc_test:with_mock(?thunk(
      krc_mock_client:lag(?CALL_TIMEOUT + 1000),
      krc_test:spawn_sync(?thunk({error, timeout} = get_req()))))
     )}.

failures_test() ->
  ?MODULE:start([{riak_port, 6666}]).

worker_crash_test() ->
  krc_test:with_mock([{pool_size, 1}], ?thunk(
    krc_mock_client:lag(500),
    krc_test:spawn_sync(?thunk({error, notfound} = get_req())),
    {links, [Pid]} = erlang:process_info(whereis(krc_server), links),
    exit(Pid, die),
    timer:sleep(100), %make sure request is routed to new worker
    Async = krc_test:spawn_async(?thunk({error, notfound} = get_req())),
    krc_test:spawn_sync(?thunk({error, notfound} = get_req())),
    krc_test:sync(Async))).

disconnected_request_test() ->
  krc_test:with_mock(?thunk(
    krc_mock_client:disconnect(),
    krc_test:spawn_sync(?thunk({error, disconnected} = get_req())),
    timer:sleep(100))). %wait for 'EXIT' message

%% A write that got {error, disconnected} is sent once, not retried, and the
%% pool survives.
disconnected_put_not_retried_test() ->
  krc_test:with_mock([{pool_size, 2}], ?thunk(
    s2_procs:spinlock(?thunk(
      map_size((sys:get_state(?MODULE))#s.connecting) =:= 0)),
    krc_mock_client:disconnect(),
    Obj = krc_obj:new(mah_bucket, mah_key, 42),
    %% The caller stays up: a retry is only sent for a live caller.
    Caller = krc_test:spawn_async(?thunk(
      {error, disconnected} = ?MODULE:put(?MODULE, Obj),
      timer:sleep(200))),
    timer:sleep(100), %wait for 'EXIT' message and the new connection
    1 = krc_mock_client:requests(),
    krc_test:sync(Caller),
    #s{pids=Pids, free=Free, busy=[], connecting=Conn} = sys:get_state(?MODULE),
    {2, 2, 0} = {map_size(Pids), length(Free), map_size(Conn)})).

disconnected_test() ->
  krc_test:with_mock([{pool_size, 2}], ?thunk(
    s2_procs:spinlock(?thunk(
      map_size((sys:get_state(?MODULE))#s.connecting) =:= 0)),
    {links, [Pid1,Pid2]} = erlang:process_info(whereis(krc_server), links),
    exit(Pid1, disconnected),
    exit(Pid2, disconnected),
    s2_procs:spinlock(?thunk(
      begin
        #s{pids=Pids, connecting=Conn} = sys:get_state(?MODULE),
        map_size(Conn) =:= 0 andalso map_size(Pids) =:= 2 andalso
          not is_map_key(Pid1, Pids) andalso not is_map_key(Pid2, Pids)
      end)),
    krc_test:spawn_sync(?thunk({error, notfound} = get_req()))
    )).

request_while_connecting_test() ->
  krc_test:with_mock(?thunk(krc_mock_client:setup_lag(300)), [{pool_size, 1}], ?thunk(
    Async = krc_test:spawn_async(?thunk({error, notfound} = get_req())),
    timer:sleep(100),
    %% Queued in krc_server, not in the mailbox of the connecting process.
    #s{free=[], busy=[], queue=Queue} = sys:get_state(?MODULE),
    1 = queue:len(Queue),
    krc_test:sync(Async))).

failed_setup_test() ->
  %% sys.eunit.config sets the level to none, which would hide crash reports.
  #{level := Level} = logger:get_primary_config(),
  ok = logger:set_primary_config(level, error),
  ok = logger:add_handler(?MODULE, ?MODULE, #{config => self()}),
  try
    krc_test:with_mock(
      ?thunk(krc_mock_client:setup_lag(50), krc_mock_client:fail_setups(1)),
      [{pool_size, 1}],
      ?thunk(
        T0 = erlang:monotonic_time(millisecond),
        krc_test:spawn_sync(?thunk({error, notfound} = get_req())),
        true = erlang:monotonic_time(millisecond) - T0 >= ?RECONNECT_DELAY,
        #s{failures=1, connecting=Connecting, pids=Pids} = sys:get_state(?MODULE),
        0 = map_size(Connecting),
        1 = map_size(Pids),
        %% Before with_mock stops krc_server, which logs a crash report.
        [] = flush_crash_reports()))
  after
    ok = logger:remove_handler(?MODULE),
    ok = logger:set_primary_config(level, Level)
  end.

%% logger handler callback, used by failed_setup_test/0
log(#{msg := {report, #{label := {proc_lib, crash}}}} = Event, #{config := Pid}) ->
  Pid ! {crash_report, Event};
log(_Event, _Config) ->
  ok.

flush_crash_reports() ->
  receive {crash_report, Event} -> [Event | flush_crash_reports()]
  after 0 -> []
  end.

%% A connection killed while it handles a request: the caller gets
%% {error, disconnected} from krc_server, and the request is not retried.
disconnected_busy_test() ->
  krc_test:with_mock([{pool_size, 1}], ?thunk(
    krc_mock_client:lag(300),
    Async = krc_test:spawn_async(?thunk({error, disconnected} = get_req())),
    timer:sleep(100),
    {links, [Pid]} = erlang:process_info(whereis(krc_server), links),
    exit(Pid, disconnected),
    krc_test:sync(Async),
    #s{busy=[], queue=Queue} = sys:get_state(?MODULE),
    true = queue:is_empty(Queue),
    1 = krc_mock_client:requests())).

%% riakc stops after a request timeout, so the connection does not take
%% another request: it is replaced.
timeout_replaces_connection_test() ->
  krc_test:with_mock([{pool_size, 1}], ?thunk(
    s2_procs:spinlock(?thunk(
      map_size((sys:get_state(?MODULE))#s.connecting) =:= 0)),
    #s{free=[Pid]} = sys:get_state(?MODULE),
    krc_mock_client:lag(200),
    _ = ?lift(?MODULE:ping(?MODULE, 50)), %the caller may time out first
    timer:sleep(100),
    false = is_process_alive(Pid),
    krc_test:spawn_sync(?thunk({error, notfound} = get_req())))).


get_index_delete_test() ->
  krc_test:with_mock(?thunk(
    {ok, []} = ?MODULE:get_index(?MODULE, mah_bucket, mah_index, 42),
    ok       = ?MODULE:delete(?MODULE, mah_bucket, mah_key))).

coverage_test() ->
  krc_test:with_mock(?thunk(
     process_flag(trap_exit, true),
     {ok, Pid} = start_link([{client, krc_mock_client}]),
     {ok, _}   = start_link(mah_krc, [{client, krc_mock_client}]),
     Pid ! foo,
     gen_server:cast(mah_krc, foo),
     {ok, bar} = code_change(foo,bar,baz))).

should_expire_conn_test() ->
  ConnTTL = 1,
  NoConnTTL = 0,
  Attrs = conn_attrs(),
  %% Override random seed to force it to be small for the tests
  Pids = #{ pid_no_expire_once => Attrs#{random_seed => 1}
          , pid_expire_once => Attrs#{random_seed => 1, expire_once => true}
          },

  %% Just created should not expire
  ?assertEqual(false, should_expire_conn(NoConnTTL, pid_no_expire_once, Pids)),
  ?assertEqual(false, should_expire_conn(ConnTTL, pid_no_expire_once, Pids)),
  ?assertEqual(false, should_expire_conn(NoConnTTL, pid_expire_once, Pids)),
  ?assertEqual(false, should_expire_conn(ConnTTL, pid_expire_once, Pids)),

  %% After connection TTL, the pid with expire once set should expire
  timer:sleep(2 * ConnTTL * 1000), % age needs to be bigger to random seed
  ?assertEqual(false, should_expire_conn(NoConnTTL, pid_no_expire_once, Pids)),
  ?assertEqual(true, should_expire_conn(NoConnTTL, pid_expire_once, Pids)),

  %% Any of the pids with conn TTL set should expire at this point
  timer:sleep(ConnTTL * 1000), % random seed gets added to timestamp
  ?assertEqual(true, should_expire_conn(ConnTTL, pid_no_expire_once, Pids)),
  ?assertEqual(true, should_expire_conn(ConnTTL, pid_expire_once, Pids)).

%% Requests.
put_req() ->
  Obj = krc_obj:new(mah_bucket, self(), 42),
  ok  = ?MODULE:put(?MODULE, Obj),
  Obj.

get_req() -> ?MODULE:get(?MODULE, mah_bucket, self()).

-endif.

%%%_* Emacs ============================================================
%%% Local Variables:
%%% allout-layout: t
%%% erlang-indent-level: 2
%%% End:
