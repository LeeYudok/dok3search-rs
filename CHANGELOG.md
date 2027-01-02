# 변경 이력

이 파일은 `dok3search` 저장소의 주요 변경 사항을 기록합니다.

## [Unreleased]

### 변경
- 바뀌지 않은 파일은 다시 읽지 않고, 본문은 압축해 한 번만 저장함 — 33,378건에서 한 건 반영 5.8초 → 1초, 디스크 1.44GB → 0.87GB. 분류 기록은 `classifications.db` 로 옮김. 처음 시작할 때 이전 데이터를 자동으로 바꾸며, 그 뒤에는 이전 버전으로 열 수 없음. 파일의 크기와 시각을 그대로 둔 채 내용만 손상된 경우는 전체 재색인에서 찾음 (#195)
- 여러 낱말로 찾으면 낱말이 일부만 있어도 중요한 낱말이 많은 문서부터 찾음. 영어 낱말의 다른 꼴과 한두 글자 틀린 낱말도 찾음. `fuzzy`를 `false`로 보내면 전처럼 모든 낱말이 있는 문서만 찾음 (#193)
- 큰따옴표로 묶은 구문은 그 낱말들이 차례로 붙어 있는 문서만 찾음. 대소문자와 낱말 사이의 문장 부호는 가리지 않고, 한글로 끝나는 구문은 뒤에 조사가 붙어도 찾음. 색인 형식이 7로 바뀌어 올린 뒤 처음 시작할 때 검색 색인을 다시 만듦 (#191)
- 영속 모드의 색인과 반영을 묶음으로 저장하고, 바뀐 문서만 새 검색 세대에 반영 — 8,000건 색인 238초 → 9초, 한 건 반영 11.9초 → 0.5초 (#189)

### 추가
- 로컬 디렉터리 소스 등록에 `extra_extensions` 선택 필드 추가 — 서비스 정의 XML 처럼 기본 확장자 밖의 형식을 소스별로 색인 (#183)
- 영속 서버 일괄 원문 조회(`POST /api/v1/files`)를 활성 색인에 연결하고 정확 식별자 모드를 본문 전체 토큰으로 확장 (#178, 닫힌 PR #182 의 커밋)
- GitHub Actions PR 필수 검사(`rust-fmt`, `rust-clippy`, `rust-test`, `frontend-build`) 추가 (#47)
- `P0-3` 인메모리 검색 서비스(`dok3-search`), Axum REST API 및 보안 헤더·정적 SPA 호스팅(`dok3-api`·`dok3-server`), React REST API 클라이언트 연동 및 로컬 폴백 구성 (#11)
- `P0-2` `dok3-core` 오류·설정(`Dok3Error`, `ServerConfig`) 및 `dok3-domain` 도메인 계약 DTO·기본 거부 ACL·Port 트레이트·계약 테스트 추가 (#10)
- 설계 문서 목록에서 인덱스와 맵의 Markdown·YAML을 각 1행으로 묶고 상세 화면에서 형식을 전환하며 두 형식 본문을 검색하도록 개선 (#5, PR #9)
- MIT 라이선스(`LICENSE`) 및 변경 이력(`CHANGELOG.md`) 추가 (#3)
- `frontend/` + `backend/rust/` 모노레포 스캐폴딩 구성 — 설계서 v1.3 기준 Rust 13개 크레이트 최소 스텁(`dok3-core` ~ `dok3-server`), `config/`·`contracts/`·`docs/`·`tests/` 디렉터리, `AGENTS.md`·`AGENTS.yaml`·`scripts/check-agents-yaml.sh` (#1, PR #2)
- React + TypeScript + Vite 기반 문서 검색 로컬 미리보기 초기 스캐폴딩 (`5a48d6c`)
