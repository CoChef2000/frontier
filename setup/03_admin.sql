-- Frontier: Admin-Ansicht "Wer ist online" (nach 01_geraete.sql und 02_konten.sql ausführen)
-- Danach dich selbst zum Admin machen (Benutzername anpassen):
--   update fr_players set is_admin = true where lower(username) = lower('DeinName');

alter table public.fr_players add column if not exists is_admin boolean not null default false;
alter table public.devices add column if not exists player_id uuid references public.fr_players(id) on delete set null;
alter table public.devices add column if not exists state text;

-- Meldung mit Konto und Zustand (Menü / spielt …). Die alte Meldung ohne Konto bleibt für ältere Versionen.
create or replace function public.ping(p_id uuid, p_version text, p_platform text, p_token text, p_state text)
returns void language plpgsql security definer set search_path = public as $$
declare v uuid;
begin
  if p_token is not null and p_token <> '' then
    select player_id into v from fr_sessions where token = p_token;
  end if;
  insert into devices (id, version, platform, player_id, state)
  values (p_id, left(p_version, 20), left(p_platform, 20), v, left(p_state, 80))
  on conflict (id) do update
    set last_seen = now(), version = excluded.version, platform = excluded.platform,
        player_id = excluded.player_id, state = excluded.state, pings = devices.pings + 1;
  insert into device_days (day, id) values ((now() at time zone 'Europe/Vienna')::date, p_id) on conflict do nothing;
end; $$;

-- Admin prüfen
create or replace function public.fr_admin_uid(p_token text)
returns uuid language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token);
begin
  if not exists (select 1 from fr_players where id = v and is_admin) then raise exception 'not_admin'; end if;
  return v;
end; $$;

-- Profil eines beliebigen Spielers (ohne Passwort, ohne Spielstand-Daten)
create or replace function public.fr_profile_of(p_player uuid)
returns json language sql stable security definer set search_path = public as $$
  select json_build_object(
    'username', p.username, 'created_at', p.created_at, 'last_login', p.last_login, 'totals', p.totals,
    'stats', (select coalesce(json_agg(s order by s.difficulty), '[]'::json) from (
               select difficulty, games, wins, losses, play_seconds, cur_streak, best_streak, best_share, fastest_win
               from fr_stats where player_id = p.id) s),
    'achievements', (select coalesce(json_agg(a order by a.unlocked_at), '[]'::json) from (
               select code, unlocked_at from fr_achievements where player_id = p.id) a),
    'mp', (select row_to_json(m) from (select games, wins, losses, play_seconds, best_streak from fr_mp_stats where player_id = p.id) m),
    'recent', (select coalesce(json_agg(r order by r.at desc), '[]'::json) from (
               select at, difficulty, won, points, map, rivals, seconds from fr_games where player_id = p.id order by at desc limit 10) r),
    'devices', (select coalesce(json_agg(d order by d.last_seen desc), '[]'::json) from (
               select upper(left(id::text, 4)) as code, platform, version, last_seen from devices where player_id = p.id order by last_seen desc limit 5) d)
  ) from fr_players p where p.id = p_player;
$$;

-- Wer ist gerade online (in den letzten 2 Minuten gemeldet), getrennt nach registriert und namenlos
create or replace function public.fr_admin_online(p_token text)
returns json language plpgsql security definer set search_path = public as $$
begin
  perform fr_admin_uid(p_token);
  return json_build_object(
    'registered', (select coalesce(json_agg(r order by r.username), '[]'::json) from (
        select p.username, d.platform, d.version, d.state, d.last_seen, upper(left(d.id::text, 4)) as code
        from devices d join fr_players p on p.id = d.player_id
        where d.last_seen > now() - interval '2 minutes') r),
    'anonymous', (select coalesce(json_agg(a order by a.first_seen), '[]'::json) from (
        select upper(left(d.id::text, 4)) as code, d.platform, d.version, d.state, d.first_seen, d.last_seen, d.pings
        from devices d
        where d.player_id is null and d.last_seen > now() - interval '2 minutes') a),
    'accounts', (select count(*) from fr_players)
  );
end; $$;

create or replace function public.fr_admin_profile(p_token text, p_username text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid;
begin
  perform fr_admin_uid(p_token);
  select id into v from fr_players where lower(username) = lower(p_username);
  if v is null then return json_build_object('error', 'not_found'); end if;
  return fr_profile_of(v);
end; $$;

-- Alle Konten (für die Admin-Liste)
create or replace function public.fr_admin_players(p_token text)
returns json language plpgsql security definer set search_path = public as $$
begin
  perform fr_admin_uid(p_token);
  return (select coalesce(json_agg(x order by x.last_seen desc nulls last), '[]'::json) from (
    select p.username, p.created_at, greatest(p.last_login, (select max(last_seen) from devices d where d.player_id = p.id)) as last_seen,
           (select coalesce(sum(games), 0) from fr_stats s where s.player_id = p.id) as games,
           (select coalesce(sum(wins), 0) from fr_stats s where s.player_id = p.id) as wins
    from fr_players p) x);
end; $$;

revoke all on function public.ping(uuid, text, text, text, text) from public;
revoke all on function public.fr_admin_uid(text) from public, anon, authenticated;
revoke all on function public.fr_profile_of(uuid) from public, anon, authenticated;
revoke all on function public.fr_admin_online(text) from public;
revoke all on function public.fr_admin_profile(text, text) from public;
revoke all on function public.fr_admin_players(text) from public;
grant execute on function public.ping(uuid, text, text, text, text) to anon, authenticated;
grant execute on function public.fr_admin_online(text) to anon, authenticated;
grant execute on function public.fr_admin_profile(text, text) to anon, authenticated;
grant execute on function public.fr_admin_players(text) to anon, authenticated;

-- Mehrspieler-Server: Adresse des Servers (dein PC) und Prüfung der Spieler
create table if not exists public.fr_server (
  id integer primary key default 1 check (id = 1),
  url text,
  updated_at timestamptz not null default now(),
  info jsonb not null default '{}'::jsonb
);
alter table public.fr_server enable row level security;
revoke all on public.fr_server from anon, authenticated;

-- Der Server meldet sich jede Minute (nur mit Admin-Konto). p_url = null heißt: Server beendet.
create or replace function public.fr_server_announce(p_token text, p_url text, p_info json)
returns void language plpgsql security definer set search_path = public as $$
begin
  perform fr_admin_uid(p_token);
  insert into fr_server (id, url, updated_at, info) values (1, p_url, now(), coalesce(p_info::jsonb, '{}'::jsonb))
  on conflict (id) do update set url = excluded.url, updated_at = now(), info = excluded.info;
end; $$;

-- Für das Spiel: Adresse und ob der Server gerade läuft (Meldung jünger als 2 Minuten)
create or replace function public.fr_server_get()
returns json language sql stable security definer set search_path = public as $$
  select coalesce((select json_build_object('url', url, 'online', url is not null and updated_at > now() - interval '2 minutes',
                                            'updated_at', updated_at, 'info', info) from fr_server where id = 1),
                  json_build_object('url', null, 'online', false));
$$;

-- Für den Server: zu welchem Konto gehört ein Anmelde-Schlüssel?
create or replace function public.fr_whoami(p_token text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token);
begin
  return (select json_build_object('username', username, 'admin', is_admin) from fr_players where id = v);
end; $$;

revoke all on function public.fr_server_announce(text, text, json) from public;
revoke all on function public.fr_server_get() from public;
revoke all on function public.fr_whoami(text) from public;
grant execute on function public.fr_server_announce(text, text, json) to anon, authenticated;
grant execute on function public.fr_server_get() to anon, authenticated;
grant execute on function public.fr_whoami(text) to anon, authenticated;

-- Freunde: Anfrage (pending) → angenommen (accepted). a = wer angefragt hat.
create table if not exists public.fr_friends (
  a uuid not null references public.fr_players(id) on delete cascade,
  b uuid not null references public.fr_players(id) on delete cascade,
  status text not null default 'pending' check (status in ('pending', 'accepted')),
  created_at timestamptz not null default now(),
  primary key (a, b),
  check (a <> b)
);
create index if not exists fr_friends_b on public.fr_friends (b);
alter table public.fr_friends enable row level security;
revoke all on public.fr_friends from anon, authenticated;

-- Beziehung zu einem anderen Spieler: none | friend | outgoing | incoming
create or replace function public.fr_relation(p_me uuid, p_other uuid)
returns text language sql stable security definer set search_path = public as $$
  select coalesce((select case when status = 'accepted' then 'friend' when a = p_me then 'outgoing' else 'incoming' end
                   from fr_friends where (a = p_me and b = p_other) or (a = p_other and b = p_me) limit 1), 'none');
$$;

-- Registrierte Spieler suchen (Name beginnt mit / enthält), höchstens 20
create or replace function public.fr_search_players(p_token text, p_query text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token); q text := lower(btrim(coalesce(p_query, '')));
begin
  if length(q) < 1 then return '[]'::json; end if;
  return (select coalesce(json_agg(x order by x.starts desc, x.username), '[]'::json) from (
    select p.username, fr_relation(v, p.id) as relation, (lower(p.username) like q || '%') as starts
    from fr_players p
    where p.id <> v and lower(p.username) like '%' || replace(replace(q, '%', ''), '_', '\_') || '%'
    order by (lower(p.username) like q || '%') desc, p.username limit 20) x);
end; $$;

-- Freund hinzufügen: fragt an; gibt es schon eine Anfrage in die Gegenrichtung, ist man gleich befreundet
create or replace function public.fr_friend_add(p_token text, p_username text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token); o uuid;
begin
  select id into o from fr_players where lower(username) = lower(btrim(p_username));
  if o is null or o = v then return json_build_object('error', 'not_found'); end if;
  if exists (select 1 from fr_friends where a = o and b = v) then
    update fr_friends set status = 'accepted' where a = o and b = v;
  else
    insert into fr_friends (a, b) values (v, o) on conflict do nothing;
  end if;
  return json_build_object('relation', fr_relation(v, o));
end; $$;

-- Anfrage annehmen (p_accept) oder ablehnen; Freund entfernen
create or replace function public.fr_friend_respond(p_token text, p_username text, p_accept boolean)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token); o uuid;
begin
  select id into o from fr_players where lower(username) = lower(btrim(p_username));
  if o is null then return json_build_object('error', 'not_found'); end if;
  if p_accept then update fr_friends set status = 'accepted' where a = o and b = v;
  else delete from fr_friends where a = o and b = v and status = 'pending'; end if;
  return json_build_object('relation', fr_relation(v, o));
end; $$;
create or replace function public.fr_friend_remove(p_token text, p_username text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token); o uuid;
begin
  select id into o from fr_players where lower(username) = lower(btrim(p_username));
  delete from fr_friends where (a = v and b = o) or (a = o and b = v);
  return json_build_object('relation', 'none');
end; $$;

-- Freundesliste mit "online" (Gerät in den letzten 2 Minuten gemeldet) und was gerade läuft
create or replace function public.fr_friend_list(p_token text)
returns json language plpgsql security definer set search_path = public as $$
declare v uuid := fr_uid(p_token);
begin
  return json_build_object(
    'friends', (select coalesce(json_agg(x order by x.online desc, x.username), '[]'::json) from (
      select p.username,
             exists (select 1 from devices d where d.player_id = p.id and d.last_seen > now() - interval '2 minutes') as online,
             (select d.state from devices d where d.player_id = p.id order by d.last_seen desc limit 1) as state,
             (select max(d.last_seen) from devices d where d.player_id = p.id) as last_seen
      from fr_friends f join fr_players p on p.id = case when f.a = v then f.b else f.a end
      where (f.a = v or f.b = v) and f.status = 'accepted') x),
    'incoming', (select coalesce(json_agg(p.username order by p.username), '[]'::json) from fr_friends f join fr_players p on p.id = f.a where f.b = v and f.status = 'pending'),
    'outgoing', (select coalesce(json_agg(p.username order by p.username), '[]'::json) from fr_friends f join fr_players p on p.id = f.b where f.a = v and f.status = 'pending')
  );
end; $$;

revoke all on function public.fr_relation(uuid, uuid) from public, anon, authenticated;
revoke all on function public.fr_search_players(text, text) from public;
revoke all on function public.fr_friend_add(text, text) from public;
revoke all on function public.fr_friend_respond(text, text, boolean) from public;
revoke all on function public.fr_friend_remove(text, text) from public;
revoke all on function public.fr_friend_list(text) from public;
grant execute on function public.fr_search_players(text, text) to anon, authenticated;
grant execute on function public.fr_friend_add(text, text) to anon, authenticated;
grant execute on function public.fr_friend_respond(text, text, boolean) to anon, authenticated;
grant execute on function public.fr_friend_remove(text, text) to anon, authenticated;
grant execute on function public.fr_friend_list(text) to anon, authenticated;
