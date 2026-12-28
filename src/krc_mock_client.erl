%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% @doc Mock Riak.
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
-module(krc_mock_client).
-behaviour(krc_riak_client).
-behaviour(gen_server).
-compile({no_auto_import, [get/1, put/2]}).

%%%_* Exports ==========================================================
%% riak_client callbacks
-export([ delete/5
        , get/5
        , get_index/5
        , get_index/6
        , ping/2
        , put/4
        , start_link/3
        ]).

%% gen_server callbacks
-export([ code_change/3
        , handle_call/3
        , handle_cast/2
        , handle_info/2
        , init/1
        , terminate/2
        ]).

%% API
-export([ connect/0
        , disconnect/0
        , fail_setups/1
        , lag/1
        , requests/0
        , setup_lag/1
        , start/0
        , stop/0
        ]).

%%%_* Includes =========================================================
-include_lib("stdlib2/include/prelude.hrl").

%%%_* Code =============================================================
%%%_ * API -------------------------------------------------------------
%% The server is started once (by the test harness).
%% All krc_server `connections' link to this single process.
start() -> gen_server:start({local, ?MODULE}, ?MODULE, [], []).

start_link(_IP, _Port, _Options) ->
  case whereis(?MODULE) of
    Pid when is_pid(Pid) -> setup(Pid);
    undefined            -> throw(missing_mock_client)
  end.

%% Like a real Riak connection, setup takes a while and may fail.
setup(Pid) ->
  {Result, Lag} = gen_server:call(Pid, setup),
  timer:sleep(Lag),
  case Result of
    ok    -> {ok, Pid};
    error -> {error, {tcp, closed}}
  end.

stop() -> ok = gen_server:call(?MODULE, stop).

%% Fault injection.
lag(Ms)        -> gen_server:call(?MODULE, {lag, Ms}).
setup_lag(Ms)  -> gen_server:call(?MODULE, {setup_lag, Ms}).
fail_setups(N) -> gen_server:call(?MODULE, {fail_setups, N}).
connect()      -> gen_server:call(?MODULE, connect).
disconnect()   -> gen_server:call(?MODULE, disconnect).

%% Number of requests handled, to check how often a request is sent.
requests()     -> gen_server:call(?MODULE, requests).

%%%_ * riak_client callbacks -------------------------------------------
delete(P, B, K, Os, T)      -> call(P, {delete,    [B, K, Os, T]  }).
get(P, B, K, Os, T)         -> call(P, {get,       [B, K, Os, T]  }).
get_index(P, B, I, K, T)    -> call(P, {get_index, [B, I, K, T]   }).
get_index(P, B, I, L, U, T) -> call(P, {get_index, [B, I, L, U, T]}).
ping(P, T)                  -> call(P, {ping,      [T]            }).
put(P, O, Os, T)            -> call(P, {put,       [O, Os, T]     }).

%% Simulate Riak timeout via gen_server timeout.
call(Pid, {_F, A} = Req) ->
  case ?lift(gen_server:call(Pid, Req, lists:last(A))) of
    {ok, ok}                               -> ok;
    {ok, _} = Ok                           -> Ok;
    {error, {lifted_exn, {timeout, _}, _}} -> {error, timeout};
    {error, _} = Err                       -> Err
  end.

%%%_ * gen_server callbacks --------------------------------------------
-record(s,
        { tabs=#{}                             :: #{{_,_} => _}
        , idxs=#{}                             :: #{{_,_} => #{_ => [_]}}
        , revdxs=#{}                           :: #{{_,_} => [{_,_}]}
        , con=true                             :: boolean()
        , lag=0                                :: timeout()
        , setup_lag=0                          :: timeout()
        , fail_setups=0                        :: non_neg_integer()
        , requests=0                           :: non_neg_integer()
        }).

init([])                                       -> {ok, #s{}}.
terminate(_, _)                                -> ok.
code_change(_, S, _)                           -> {ok, S}.

handle_call(connect,    _, #s{con=false} = S)  -> {reply, ok, S#s{con=true}};
handle_call(disconnect, _, #s{con=true}  = S)  -> {reply, ok, S#s{con=false}};
handle_call({lag, Ms},  _, #s{}          = S)  -> {reply, ok, S#s{lag=Ms}};
handle_call({setup_lag, Ms}, _, #s{}     = S)  -> {reply, ok, S#s{setup_lag=Ms}};
handle_call({fail_setups, N}, _, #s{}    = S)  -> {reply, ok, S#s{fail_setups=N}};
handle_call(setup, _, #s{fail_setups=0}  = S)  -> {reply, {ok, S#s.setup_lag}, S};
handle_call(setup, _, #s{fail_setups=N}  = S)  -> {reply, {error, S#s.setup_lag},
                                                   S#s{fail_setups=N-1}};
handle_call(requests,   _, #s{requests=N}= S)  -> {reply, N, S};
handle_call({F, A},     _, #s{requests=N}= S0) -> {S, Ret} = do_call(F, A, S0),
                                                  {reply, Ret, S#s{requests=N+1}};
handle_call(stop,       _, S)                  -> {stop, normal, ok, S}.

handle_cast(_Msg, S)                           -> {stop, bad_cast, S}.
handle_info(_Msg, S)                           -> {stop, bad_info, S}.

%%%_ * Internals -------------------------------------------------------
do_call(_, _, #s{con=false} = S) ->
  {S, {error, disconnected}};
do_call(F, A, #s{lag=Lag} = S) ->
  timer:sleep(Lag),
  do(F, A, S).

do(get, [B, K, _, _], #s{tabs=Tabs} = S) ->
  {S, case maps:find({B, K}, Tabs) of
        {ok, Obj} -> {ok, Obj};
        error -> {error, notfound}
      end};
do(get_index, [B, I, K, _], #s{idxs=Idxs} = S) ->
  {S, case maps:find(K, maps:get({B, I}, Idxs, #{})) of
        {ok, _} = Ok      -> Ok;
        error -> {ok, []}
      end};
do(get_index, [B, I, L, U, _], #s{idxs=Idxs} = S) ->
  {S, case maps:find({B, I}, Idxs) of
        {ok, IndexMap} ->
          {ok, [V || K <- maps:keys(IndexMap), L =< K, K =< U, V <- maps:get(K, IndexMap)]};
        error -> 
          {ok, []}
      end};
do(ping, [_], S) ->
  {S, ok};
do(put, [Object, _, _], #s{tabs=Tabs0, idxs=Idxs0, revdxs=Revdxs0} = S) ->
  Bucket  = krc_obj:bucket(Object),
  Key     = krc_obj:key(Object),
  Indices = krc_obj:indices(Object),
  Tabs    = maps:put({Bucket, Key}, Object, Tabs0),
  IdxsRes    = lists:foldl(
              fun({Idx, IdxKey}, Idxs) ->
                Values = maps:get({Bucket, Idx}, Idxs, #{}),
                maps:put({Bucket, Idx}, 
                          maps:update_with(IdxKey, fun(Ks) -> [Key|Ks] end, [Key], Values), 
                          Idxs)
              end, Idxs0, Indices),
  RevdxsRes  = lists:foldl(
              fun(Index, Revdxs) ->
                maps:update_with({Bucket, Key}, fun(Is) -> [Index|Is] end, [Index], Revdxs)
              end, Revdxs0, Indices),
  {S#s{tabs=Tabs, idxs=IdxsRes, revdxs=RevdxsRes}, ok};
do(delete, [Bucket, K, _, _], #s{tabs=Tabs0, idxs=Idxs0, revdxs=Revdxs0} = S) ->
  Indices = maps:get({Bucket, K}, Revdxs0, []),
  Tabs    = maps:remove({Bucket, K}, Tabs0),
  IdxsRes    = lists:foldl(
               fun({Idx, IdxKey}, Idxs) ->
               Values = maps:get({Bucket, Idx}, Idxs, #{}),
                 maps:put({Bucket, Idx}, 
                          maps:update_with(IdxKey, fun(Ks) -> Ks -- [K] end, [], Values),
                          Idxs)
               end, Idxs0, Indices),
   Revdxs  = maps:remove({Bucket, K}, Revdxs0),
  {S#s{tabs=Tabs, idxs=IdxsRes, revdxs=Revdxs}, ok}.

%%%_* Tests ============================================================
-ifdef(TEST).
-include_lib("eunit/include/eunit.hrl").

get_put_delete_test() ->
  {ok, Pid}         = start(),

  Obj               = krc_obj:new(mah_bucket, mah_key, mah_val),
  {error, notfound} = get(Pid, mah_bucket, mah_key, [], 1000),
  ok                = put(Pid, Obj, [], 1000),
  {ok, Obj}         = get(Pid, mah_bucket, mah_key, [], 1000),
  ok                = delete(Pid, mah_bucket, mah_key, [], 1000),
  {error, notfound} = get(Pid, mah_bucket, mah_key, [], 1000),

  stop().

index_test() ->
  {ok, Pid}        = start(),

  ObjA0            = krc_obj:new(mah_bucket1, mah_key1, mah_val1),
  ObjB0            = krc_obj:new(mah_bucket2, mah_key2, mah_val2),
  Indices          = [ {mah_idx1, mah_idxkey1}
                     , {mah_idx2, mah_idxkey2}
                     ],
  ObjA             = krc_obj:set_indices(ObjA0, Indices),
  ObjB             = krc_obj:set_indices(ObjB0, Indices),
  ok               = put(Pid, ObjA, [], 1000),
  ok               = put(Pid, ObjB, [], 1000),

  {ok, []}         = get_index(Pid, yo_bucket, yo_idx, yo_idxkey, 1000),

  {ok, [mah_key1]} = get_index(Pid, mah_bucket1, mah_idx1, mah_idxkey1, 1000),
  {ok, [mah_key1]} = get_index(Pid, mah_bucket1, mah_idx2, mah_idxkey2, 1000),
  {ok, [mah_key2]} = get_index(Pid, mah_bucket2, mah_idx1, mah_idxkey1, 1000),
  {ok, [mah_key2]} = get_index(Pid, mah_bucket2, mah_idx2, mah_idxkey2, 1000),

  ok               = delete(Pid, mah_bucket1, mah_key1, [], 1000),
  ok               = delete(Pid, mah_bucket2, mah_key2, [], 1000),

  {ok, []}         = get_index(Pid, mah_bucket1, mah_idx1, mah_idxkey1, 1000),
  {ok, []}         = get_index(Pid, mah_bucket1, mah_idx2, mah_idxkey2, 1000),
  {ok, []}         = get_index(Pid, mah_bucket2, mah_idx1, mah_idxkey1, 1000),
  {ok, []}         = get_index(Pid, mah_bucket2, mah_idx2, mah_idxkey2, 1000),

  stop().

range_test() ->
  {ok, Pid}        = start(),

  ObjA0            = krc_obj:new(mah_bucket1, mah_key1, mah_val1),
  Indices          = [ {mah_idx1, 10}
                     ],
  ObjA             = krc_obj:set_indices(ObjA0, Indices),
  ok               = put(Pid, ObjA, [], 1000),

  {ok, []}         = get_index(Pid, mah_bucket1, mah_idx1, 0,  5,  1000),
  {ok, [mah_key1]} = get_index(Pid, mah_bucket1, mah_idx1, 5,  10, 1000),
  {ok, [mah_key1]} = get_index(Pid, mah_bucket1, mah_idx1, 10, 20, 1000),
  ok               = delete(Pid, mah_bucket1, mah_key1, [], 1000),
  {ok, []}         = get_index(Pid, mah_bucket1, mah_idx1, 0, 20, 1000),

  stop().

coverage_test() ->
  {error, _} = ?lift(start_link(ip, port, opts)),
  {ok, Pid1} = start(),
  Pid1 ! info,
  timer:sleep(100),
  {ok, Pid2} = start(),
  gen_server:cast(Pid2, msg),
  {ok, bar} = code_change(foo, bar, baz).

-endif.

%%%_* Emacs ============================================================
%%% Local Variables:
%%% allout-layout: t
%%% erlang-indent-level: 2
%%% End:

