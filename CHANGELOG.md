# 변경 이력

이 파일은 `dok3search` 저장소의 주요 변경 사항을 기록합니다.

## [Unreleased]

### 수정
- `SearchPort::lookup_files`의 빈 기본 구현을 없애, 래퍼 포트가 위임을 빠뜨리면 영속 모드처럼 빈 결과를 내는 대신 컴파일 오류가 나게 했다 (#178)

### 변경
- `POST /api/v1/files` 계약을 `dok3search-go`와 통일: 요청 `include_body` 기본 `false`(별칭 `body`), 응답 항목에 `document_id`·`title`·`language`·`acl_scope` 추가, `body`는 요청 시에만 포함, `files`는 `(source_id, path)` 순 정렬 (#178)

### 추가
- 로컬 디렉터리 소스 등록에 `extra_extensions` 선택 필드 추가 — 서비스 정의 XML 처럼 기본 확장자 밖의 형식을 소스별로 색인 (#183)
- 영속 서버 일괄 원문 조회(`POST /api/v1/files`)를 활성 색인에 연결하고 정확 식별자 모드를 본문 전체 토큰으로 확장 (#178, 닫힌 PR #182 의 커밋)
- `dok3search-design/conformance` 공통 적합성 테스트를 CI `conformance` 작업과 `scripts/run-conformance.sh`로 실행. `DOK3_CONFORMANCE_REF`로 design 커밋을 고정해 `dok3search-go`와 같은 기준으로 검증한다 (#178)
- GitHub Actions PR 필수 검사(`rust-fmt`, `rust-clippy`, `rust-test`, `frontend-build`) 추가 (#47)
- `P0-3` 인메모리 검색 서비스(`dok3-search`), Axum REST API 및 보안 헤더·정적 SPA 호스팅(`dok3-api`·`dok3-server`), React REST API 클라이언트 연동 및 로컬 폴백 구성 (#11)
- `P0-2` `dok3-core` 오류·설정(`Dok3Error`, `ServerConfig`) 및 `dok3-domain` 도메인 계약 DTO·기본 거부 ACL·Port 트레이트·계약 테스트 추가 (#10)
- 설계 문서 목록에서 인덱스와 맵의 Markdown·YAML을 각 1행으로 묶고 상세 화면에서 형식을 전환하며 두 형식 본문을 검색하도록 개선 (#5, PR #9)
- MIT 라이선스(`LICENSE`) 및 변경 이력(`CHANGELOG.md`) 추가 (#3)
- `frontend/` + `backend/rust/` 모노레포 스캐폴딩 구성 — 설계서 v1.3 기준 Rust 13개 크레이트 최소 스텁(`dok3-core` ~ `dok3-server`), `config/`·`contracts/`·`docs/`·`tests/` 디렉터리, `AGENTS.md`·`AGENTS.yaml`·`scripts/check-agents-yaml.sh` (#1, PR #2)
- React + TypeScript + Vite 기반 문서 검색 로컬 미리보기 초기 스캐폴딩 (`5a48d6c`)
