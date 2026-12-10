# shquantdb 에 Cloudflare Access 를 걸지 정하기

**Date raised**: 2026-12-10
**Source**: SungKyeol/sk-db#7 구현 중 발견 (impl-sk-db-7 pane, caller 결정 기록). 근거 실측은 이 레포 ADR-0002 (2026-06-19).
**Status**: Deferred

## Motivation

`shquantdb.alphawaves.vip` 는 Cloudflare Access 정책 없이 열려 있다. ADR-0002 의 2026-06-19 실측대로, `cloudflared access tcp` 를 hostname 에 붙이면 서비스토큰 없이 Postgres 비밀번호 인증까지 닿고 superuser 로 `ai_ready` 실데이터 조회까지 된다. hostname 을 아는 누구에게나 superuser 비밀번호 하나가 인터넷 쪽 마지막 방어선이다.

같은 구조의 새 DB `skdb` (SungKyeol/sk-db, `skdb.alphawaves.vip`) 는 sk-db#7 에서 Access 앱 + Service Auth 정책 + service token 을 걸기로 정했다 (caller 결정, 2026-12-10). quantdb 만 비밀번호 수준으로 남는다.

severity: non_critical — 재현된 결함이나 사고가 아니라 보호 수준의 선택이고, 비밀번호 인증은 살아 있다.

## Proposed approach

정할 것: quantdb 에도 같은 것을 걸지 (A), 비밀번호만 유지 (B), 또는 다른 보호 (예: `pg_hba` 로 tunnel 경로의 superuser 차단).

(A) 를 고르면 코드 변경은 없다 — `QuantDB` 는 `cf_client_id`/`cf_client_secret` 가 주어지면 이미 토큰을 주입한다 (`_service_token_env`, ADR-0002). 할 일은:

1. Cloudflare 대시보드: `shquantdb.alphawaves.vip` 에 Access 앱, Service Auth 정책, service token 발급 (사람 단계).
2. quantdb 를 쓰는 모든 PC 의 `.env` 에 `CF_ACCESS_CLIENT_ID` / `CF_ACCESS_CLIENT_SECRET` 를 채운다. 순서는 토큰 배포가 먼저, 정책 강제가 나중 (반대면 토큰 없는 PC 가 즉시 끊긴다).
3. ADR-0002 에 Amendment: "현재 미강제" 실측 문장을 강제 상태로 갱신. "mandatory 토큰 가드를 다시 도입하지 말 것" 은 그대로 둘지 함께 정한다.

토큰 사용처 파생 명령: `git grep -n -E "CF_ACCESS_CLIENT|cf_client_id" -- . ':!docs'` (이 레포 기준; 다른 레포·PC 의 `.env` 는 리터럴 grep 이 못 본다).

## Non-goals

- `skdb` 쪽 설정 (sk-db#7 이 다룬다).
- `CONTEXT.md:22` 의 "quantdb 배포본 접속에 필수" 문구는 ADR-0002 와 어긋나 있다 (현재는 선택). 이 note 의 결정 뒤 그 결과에 맞춰 함께 고친다.
