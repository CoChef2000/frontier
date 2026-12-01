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
