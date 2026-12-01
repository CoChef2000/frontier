-- Frontier: Konten (Benutzername + Passwort, ohne E-Mail), Profil, Erfolge, Cloud-Spielstand
-- Einmal im Supabase SQL Editor ausführen. Kann gefahrlos noch einmal ausgeführt werden.
-- Von außen geht alles nur über die fr_-Funktionen; die Tabellen selbst sind gesperrt.

create extension if not exists pgcrypto with schema extensions;

create table if not exists public.fr_players (
  id uuid primary key default gen_random_uuid(),
  username text not null,
  pw_hash text not null,
  created_at timestamptz not null default now(),
  last_login timestamptz,
  fails integer not null default 0,
  locked_until timestamptz,
  totals jsonb not null default '{}'::jsonb
);
create unique index if not exists fr_players_name on public.fr_players (lower(username));

create table if not exists public.fr_sessions (
  token text primary key,
  player_id uuid not null references public.fr_players(id) on delete cascade,
  created_at timestamptz not null default now(),
  last_used timestamptz not null default now()
);
create index if not exists fr_sessions_player on public.fr_sessions (player_id);

-- Statistik je Schwierigkeitsgrad (0 = Leicht, 1 = Normal, 2 = Schwer)
create table if not exists public.fr_stats (
  player_id uuid not null references public.fr_players(id) on delete cascade,
  difficulty smallint not null,
  games integer not null default 0,
  wins integer not null default 0,
  losses integer not null default 0,
  play_seconds bigint not null default 0,
  cur_streak integer not null default 0,
  best_streak integer not null default 0,
  best_share real not null default 0,
  fastest_win integer,
  primary key (player_id, difficulty)
);

create table if not exists public.fr_achievements (
  player_id uuid not null references public.fr_players(id) on delete cascade,
  code text not null,
  unlocked_at timestamptz not null default now(),
  primary key (player_id, code)
);

-- Multiplayer-Statistik (eine Zeile je Spieler)
create table if not exists public.fr_mp_stats (
  player_id uuid primary key references public.fr_players(id) on delete cascade,
  games integer not null default 0,
  wins integer not null default 0,
  losses integer not null default 0,
  play_seconds bigint not null default 0,
  cur_streak integer not null default 0,
  best_streak integer not null default 0,
  best_share real not null default 0,
  fastest_win integer
);

-- jede gewertete Partie (für die Rangliste nach Zeitraum)
create table if not exists public.fr_games (
  id bigint generated always as identity primary key,
  player_id uuid not null references public.fr_players(id) on delete cascade,
  at timestamptz not null default now(),
  difficulty smallint not null,
  won boolean not null,
  points integer not null default 0,
  map text,
  rivals integer,
  seconds integer
);
create index if not exists fr_games_at on public.fr_games (at);
create index if not exists fr_games_player on public.fr_games (player_id, at);

-- ein Cloud-Spielstand je Spieler (wie "Fortsetzen")
create table if not exists public.fr_saves (
  player_id uuid primary key references public.fr_players(id) on delete cascade,
  data text not null,
  meta jsonb not null default '{}'::jsonb,
  updated_at timestamptz not null default now()
);

alter table public.fr_players enable row level security;
alter table public.fr_sessions enable row level security;
alter table public.fr_stats enable row level security;
alter table public.fr_achievements enable row level security;
alter table public.fr_saves enable row level security;
alter table public.fr_games enable row level security;
alter table public.fr_mp_stats enable row level security;
revoke all on public.fr_players, public.fr_sessions, public.fr_stats, public.fr_achievements, public.fr_saves, public.fr_games, public.fr_mp_stats from anon, authenticated;

-- Ranglistenpunkte für einen Sieg: Schwierigkeit × Rivalen × Karte (Niederlage: 0)
--   Leicht 10, Normal 30, Schwer 60 · Rivalen: bis 12 ×0,75, bis 24 ×1, bis 32 ×1,15, bis 54 ×1,3, mehr ×1,5
--   Karte: Welt ×1,25, Kontinente ×1, Länder ×0,85
create or replace function public.fr_points(p_difficulty int, p_won boolean, p_rivals int, p_map text)
returns integer language sql immutable as $$
  select case when not p_won then 0 else round(
    (array[10, 30, 60])[least(2, greatest(0, p_difficulty)) + 1]
    * case when p_rivals <= 12 then 0.75 when p_rivals <= 24 then 1.0 when p_rivals <= 32 then 1.15 when p_rivals <= 54 then 1.3 else 1.5 end
    * case when p_map = 'world' then 1.25 when p_map in ('austria', 'italy', 'britain', 'japan', 'germany') then 0.85 else 1.0 end
  )::int end;
$$;

-- Sitzung prüfen: liefert die Spieler-ID oder bricht mit "not_authenticated" ab
create or replace function public.fr_uid(p_token text)
returns uuid language plpgsql security definer set search_path = public as $$
declare v uuid;
begin
  update fr_sessions set last_used = now()
   where token = p_token and last_used > now() - interval '90 days'
   returning player_id into v;
  if v is null then raise exception 'not_authenticated'; end if;
  return v;
end; $$;

create or replace function public.fr_new_session(p_player uuid)
returns text language plpgsql security definer set search_path = public, extensions as $$
declare t text := encode(extensions.gen_random_bytes(32), 'hex');
begin
  insert into fr_sessions (token, player_id) values (t, p_player);
  -- höchstens 10 Geräte gleichzeitig angemeldet
  delete from fr_sessions where player_id = p_player and token not in (
    select token from fr_sessions where player_id = p_player order by last_used desc limit 10);
  return t;
end; $$;

create or replace function public.fr_register(p_user text, p_pass text)
returns json language plpgsql security definer set search_path = public, extensions as $$
declare u text := btrim(p_user); v uuid;
begin
  if u !~ '^[A-Za-z0-9ÄÖÜäöüß_-]{3,16}$' then return json_build_object('error', 'bad_username'); end if;
  if length(p_pass) < 6 or length(p_pass) > 72 then return json_build_object('error', 'bad_password'); end if;
  if exists (select 1 from fr_players where lower(username) = lower(u)) then return json_build_object('error', 'username_taken'); end if;
  insert into fr_players (username, pw_hash, last_login)
  values (u, extensions.crypt(p_pass, extensions.gen_salt('bf', 8)), now())
  returning id into v;
  return json_build_object('token', fr_new_session(v), 'username', u);
end; $$;

create or replace function public.fr_login(p_user text, p_pass text)
returns json language plpgsql security definer set search_path = public, extensions as $$
declare p fr_players;
begin
  select * into p from fr_players where lower(username) = lower(btrim(p_user));
  -- Fehler als Antwort statt Ausnahme, damit der Fehlversuch-Zähler gespeichert bleibt
  if p.id is null then
    perform extensions.crypt(p_pass, extensions.gen_salt('bf', 8)); -- gleich lange rechnen wie bei echtem Namen
    return json_build_object('error', 'bad_login');
  end if;
  if p.locked_until is not null and p.locked_until > now() then return json_build_object('error', 'locked'); end if;
  if p.pw_hash <> extensions.crypt(p_pass, p.pw_hash) then
    -- nach 5 Fehlversuchen 2 Minuten gesperrt
    update fr_players set
      locked_until = case when fails + 1 >= 5 then now() + interval '2 minutes' else null end,
      fails = case when fails + 1 >= 5 then 0 else fails + 1 end
     where id = p.id;
    return json_build_object('error', 'bad_login');
  end if;
  update fr_players set fails = 0, locked_until = null, last_login = now() where id = p.id;
  return json_build_object('token', fr_new_session(p.id), 'username', p.username);
end; $$;

create or replace function public.fr_logout(p_token text)
returns void language sql security definer set search_path = public as $$
  delete from fr_sessions where token = p_token;
$$;

drop function if exists public.fr_change_password(text, text, text);
create or replace function public.fr_change_password(p_token text, p_old text, p_new text)
returns json language plpgsql security definer set search_path = public, extensions as $$
declare v uuid := fr_uid(p_token); h text;
begin
  select pw_hash into h from fr_players where id = v;
  if h <> extensions.crypt(p_old, h) then return json_build_object('error', 'bad_login'); end if;
  if length(p_new) < 6 or length(p_new) > 72 then return json_build_object('error', 'bad_password'); end if;
  update fr_players set pw_hash = extensions.crypt(p_new, extensions.gen_salt('bf', 8)) where id = v;
  delete from fr_sessions where player_id = v and token <> p_token; -- andere Geräte abmelden
  return json_build_object('ok', true);
end; $$;

create or replace function public.fr_profile(p_token text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token);
begin
  return (select json_build_object(
    'username', p.username,
    'created_at', p.created_at,
    'totals', p.totals,
    'stats', (select coalesce(json_agg(s order by s.difficulty), '[]'::json) from (
               select difficulty, games, wins, losses, play_seconds, cur_streak, best_streak, best_share, fastest_win
               from fr_stats where player_id = v) s),
    'achievements', (select coalesce(json_agg(a order by a.unlocked_at), '[]'::json) from (
               select code, unlocked_at from fr_achievements where player_id = v) a),
    'save', (select json_build_object('meta', meta, 'updated_at', updated_at) from fr_saves where player_id = v),
    'mp', (select row_to_json(m) from (select games, wins, losses, play_seconds, cur_streak, best_streak, best_share, fastest_win
                                         from fr_mp_stats where player_id = v) m)
  ) from fr_players p where p.id = v);
end; $$;

-- Ergebnis einer Partie melden. p_game: {difficulty, won, seconds, share, map, rivals,
--   boats, planes, bombs, nukes, betrayals, omni, max_level}
-- Gibt die neu freigeschalteten Erfolge und das aktuelle Profil zurück.
create or replace function public.fr_report(p_token text, p_game json)
returns json language plpgsql security definer set search_path = public as $$
declare
  v uuid := fr_uid(p_token);
  d smallint := least(2, greatest(0, coalesce((p_game->>'difficulty')::int, 1)));
  won boolean := coalesce((p_game->>'won')::boolean, false);
  secs integer := least(86400, greatest(0, coalesce((p_game->>'seconds')::int, 0)));
  share real := least(100, greatest(0, coalesce((p_game->>'share')::real, 0)));
  t jsonb;
  st fr_stats;
  got text[] := '{}';
  c text;
begin
  insert into fr_stats (player_id, difficulty) values (v, d) on conflict do nothing;
  insert into fr_games (player_id, difficulty, won, points, map, rivals, seconds)
  values (v, d, won, fr_points(d, won, coalesce((p_game->>'rivals')::int, 24), p_game->>'map'),
          left(p_game->>'map', 20), coalesce((p_game->>'rivals')::int, 0), secs);
  update fr_stats set
    games = games + 1,
    wins = wins + (case when won then 1 else 0 end),
    losses = losses + (case when won then 0 else 1 end),
    play_seconds = play_seconds + secs,
    cur_streak = case when won then cur_streak + 1 else 0 end,
    best_streak = greatest(best_streak, case when won then cur_streak + 1 else 0 end),
    best_share = greatest(best_share, share),
    fastest_win = case when won and secs > 0 then least(coalesce(fastest_win, secs), secs) else fastest_win end
   where player_id = v and difficulty = d
   returning * into st;

  -- Gesamtzähler
  update fr_players set totals = jsonb_build_object(
      'boats',     coalesce((totals->>'boats')::int, 0)     + least(100000, greatest(0, coalesce((p_game->>'boats')::int, 0))),
      'planes',    coalesce((totals->>'planes')::int, 0)    + least(100000, greatest(0, coalesce((p_game->>'planes')::int, 0))),
      'bombs',     coalesce((totals->>'bombs')::int, 0)     + least(100000, greatest(0, coalesce((p_game->>'bombs')::int, 0))),
      'nukes',     coalesce((totals->>'nukes')::int, 0)     + least(100000, greatest(0, coalesce((p_game->>'nukes')::int, 0))),
      'betrayals', coalesce((totals->>'betrayals')::int, 0) + least(1000, greatest(0, coalesce((p_game->>'betrayals')::int, 0))),
      'omni',      coalesce((totals->>'omni')::int, 0)      + least(1000, greatest(0, coalesce((p_game->>'omni')::int, 0))),
      'max_level', greatest(coalesce((totals->>'max_level')::int, 1), least(5, coalesce((p_game->>'max_level')::int, 1)))
    ) where id = v returning totals into t;

  -- Erfolge prüfen
  if (select sum(wins) from fr_stats where player_id = v) >= 1 then got := array_append(got, 'erster_sieg'); end if;
  if (select sum(games) from fr_stats where player_id = v) >= 10 then got := array_append(got, 'veteran'); end if;
  if (select sum(games) from fr_stats where player_id = v) >= 50 then got := array_append(got, 'feldherr'); end if;
  if (select max(best_streak) from fr_stats where player_id = v) >= 3 then got := array_append(got, 'serie3'); end if;
  if (select max(best_streak) from fr_stats where player_id = v) >= 5 then got := array_append(got, 'serie5'); end if;
  if (select max(best_streak) from fr_stats where player_id = v) >= 10 then got := array_append(got, 'serie10'); end if;
  if won and d = 2 then got := array_append(got, 'meister'); end if;
  if won and p_game->>'map' = 'world' then got := array_append(got, 'welteroberer'); end if;
  if won and secs > 0 and secs < 15 * 60 then got := array_append(got, 'blitzsieg'); end if;
  if won and coalesce((p_game->>'rivals')::int, 0) >= 50 then got := array_append(got, 'gegen_alle'); end if;
  if share >= 50 then got := array_append(got, 'grossreich'); end if;
  if (t->>'boats')::int >= 100 then got := array_append(got, 'admiral'); end if;
  if (t->>'planes')::int >= 10 then got := array_append(got, 'fliegerass'); end if;
  if (t->>'nukes')::int >= 1 then got := array_append(got, 'atommacht'); end if;
  if (t->>'betrayals')::int >= 1 then got := array_append(got, 'verraeter'); end if;
  if (t->>'omni')::int >= 1 then got := array_append(got, 'grossangriff'); end if;
  if (t->>'max_level')::int >= 5 then got := array_append(got, 'baumeister'); end if;

  got := array(select x from unnest(got) x where not exists (
    select 1 from fr_achievements a where a.player_id = v and a.code = x));
  foreach c in array got loop
    insert into fr_achievements (player_id, code) values (v, c) on conflict do nothing;
  end loop;

  return json_build_object('new', to_json(got), 'profile', fr_profile(p_token),
    'points', fr_points(d, won, coalesce((p_game->>'rivals')::int, 24), p_game->>'map'));
end; $$;

-- Rangliste (nur für Angemeldete): p_difficulty -1 = alle, 0/1/2; p_period 'week' | 'month' | 'all'
-- Fair: je Spieler zählen nur die 10 punktstärksten Partien im Zeitraum.
create or replace function public.fr_leaderboard(p_token text, p_difficulty int, p_period text)
returns json language plpgsql security definer set search_path = public as $$
declare
  v uuid := fr_uid(p_token);
  since timestamptz := case p_period
    when 'week'  then date_trunc('week',  now() at time zone 'Europe/Vienna') at time zone 'Europe/Vienna'
    when 'month' then date_trunc('month', now() at time zone 'Europe/Vienna') at time zone 'Europe/Vienna'
    else '-infinity'::timestamptz end;
begin
  return (
    with g as (
      select player_id, points, won, row_number() over (partition by player_id order by points desc, at) as rn
      from fr_games where at >= since and (p_difficulty < 0 or difficulty = p_difficulty)
    ), agg as (
      select player_id, coalesce(sum(points) filter (where rn <= 10), 0)::int as points,
             count(*)::int as games, count(*) filter (where won)::int as wins
      from g group by player_id
    ), board as (
      select a.*, p.username, (a.player_id = v) as me,
             rank() over (order by a.points desc, a.wins desc, a.games asc) as rank
      from agg a join fr_players p on p.id = a.player_id
    )
    select json_build_object(
      'rows', (select coalesce(json_agg(b order by b.rank, b.username), '[]'::json) from (
                 select rank, username, points, wins, games, me from board order by rank, username limit 50) b),
      'me',   (select row_to_json(m) from (select rank, username, points, wins, games, me from board where me) m),
      'players', (select count(*) from board)
    )
  );
end; $$;

-- Ergebnis einer Multiplayer-Partie (eigene Statistik, zählt nicht für Rangliste und Erfolge)
create or replace function public.fr_report_mp(p_token text, p_game json)
returns json language plpgsql security definer set search_path = public as $$
declare
  v uuid := fr_uid(p_token);
  won boolean := coalesce((p_game->>'won')::boolean, false);
  secs integer := least(86400, greatest(0, coalesce((p_game->>'seconds')::int, 0)));
  share real := least(100, greatest(0, coalesce((p_game->>'share')::real, 0)));
begin
  insert into fr_mp_stats (player_id) values (v) on conflict do nothing;
  update fr_mp_stats set
    games = games + 1, wins = wins + (case when won then 1 else 0 end), losses = losses + (case when won then 0 else 1 end),
    play_seconds = play_seconds + secs,
    cur_streak = case when won then cur_streak + 1 else 0 end,
    best_streak = greatest(best_streak, case when won then cur_streak + 1 else 0 end),
    best_share = greatest(best_share, share),
    fastest_win = case when won and secs > 0 then least(coalesce(fastest_win, secs), secs) else fastest_win end
   where player_id = v;
  return fr_profile(p_token);
end; $$;

-- Cloud-Spielstand
create or replace function public.fr_save_put(p_token text, p_data text, p_meta json)
returns timestamptz language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token); ts timestamptz := now();
begin
  if length(p_data) > 3000000 then raise exception 'too_big'; end if;
  insert into fr_saves (player_id, data, meta, updated_at) values (v, p_data, coalesce(p_meta::jsonb, '{}'::jsonb), ts)
  on conflict (player_id) do update set data = excluded.data, meta = excluded.meta, updated_at = ts;
  return ts;
end; $$;

create or replace function public.fr_save_get(p_token text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token);
begin
  return (select json_build_object('data', data, 'meta', meta, 'updated_at', updated_at) from fr_saves where player_id = v);
end; $$;

create or replace function public.fr_save_clear(p_token text)
returns void language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token);
begin
  delete from fr_saves where player_id = v;
end; $$;

-- Nur für dich im SQL Editor (nicht von außen aufrufbar): Passwort zurücksetzen
--   select fr_admin_set_password('Benutzername', 'neuesPasswort');
create or replace function public.fr_admin_set_password(p_user text, p_pass text)
returns text language plpgsql security definer set search_path = public, extensions as $$
declare v uuid;
begin
  update fr_players set pw_hash = extensions.crypt(p_pass, extensions.gen_salt('bf', 8)), fails = 0, locked_until = null
   where lower(username) = lower(p_user) returning id into v;
  if v is null then return 'Benutzer nicht gefunden'; end if;
  delete from fr_sessions where player_id = v;
  return 'Passwort geändert';
end; $$;

-- Rechte: nur die öffentlichen Funktionen sind von außen aufrufbar
revoke all on function public.fr_uid(text) from public, anon, authenticated;
revoke all on function public.fr_new_session(uuid) from public, anon, authenticated;
revoke all on function public.fr_admin_set_password(text, text) from public, anon, authenticated;
revoke all on function public.fr_register(text, text) from public;
revoke all on function public.fr_login(text, text) from public;
revoke all on function public.fr_logout(text) from public;
revoke all on function public.fr_change_password(text, text, text) from public;
revoke all on function public.fr_profile(text) from public;
revoke all on function public.fr_report(text, json) from public;
revoke all on function public.fr_save_put(text, text, json) from public;
revoke all on function public.fr_save_get(text) from public;
revoke all on function public.fr_save_clear(text) from public;
revoke all on function public.fr_report_mp(text, json) from public;
revoke all on function public.fr_leaderboard(text, int, text) from public;
revoke all on function public.fr_points(int, boolean, int, text) from public, anon, authenticated;
grant execute on function public.fr_register(text, text) to anon, authenticated;
grant execute on function public.fr_login(text, text) to anon, authenticated;
grant execute on function public.fr_logout(text) to anon, authenticated;
grant execute on function public.fr_change_password(text, text, text) to anon, authenticated;
grant execute on function public.fr_profile(text) to anon, authenticated;
grant execute on function public.fr_report(text, json) to anon, authenticated;
grant execute on function public.fr_save_put(text, text, json) to anon, authenticated;
grant execute on function public.fr_save_get(text) to anon, authenticated;
grant execute on function public.fr_save_clear(text) to anon, authenticated;
grant execute on function public.fr_report_mp(text, json) to anon, authenticated;
grant execute on function public.fr_leaderboard(text, int, text) to anon, authenticated;
