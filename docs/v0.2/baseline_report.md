# Rabbit v0.2 R0 기준선

R0의 PR-01 기준선을 완료했다. 원본, 가이드, B0/B1/B2 제품 시험과 프런트엔드 빌드를 확인했다. B0에서 원본 parser와 기존 시험 oracle의 충돌 1건을 재현해 그대로 기록했다. Windows, Pi/provider, 실제 대상, Burp는 검증하지 않았다.

## 원본과 데이터

- `Rabbit0007/Rabbit`의 원격 `HEAD`는 `refs/heads/main`이었다. 원격 `main`, 새 체크아웃의 `origin/main`, 작업 시작점과 가이드 기준이 모두 `bbb66eb8197fb667089509463a3a523abc9b15aa`였다. 시작점과 원격 추적 브랜치의 커밋 차이는 양쪽 모두 0이었다. `contracts/source_lock.json`을 갱신할 근거가 없다.
- `/Users/sehun/Projects/Rabbit`에 새로 체크아웃하고 `dot/r0-v02`에서 작업했다. 제한된 검색에서 Git 루트 63곳의 로컬 원격 설정을 확인했으나 Rabbit 체크아웃이나 인계할 v0.1 작업을 찾지 못했다. 다른 저장소는 변경하지 않았으며 `reuse_inventory.md`는 만들지 않았다.
- `cairn/src/cairn/server/db.py`가 지정한 기본 위치 `~/.local/share/cairn/cairn.db`에 기존 파일이 있다. 이 체크아웃의 DB라고 가정하지 않았다. 파일 존재와 크기만 확인했으며, DB나 인증 데이터를 열거나 복사하지 않았다. `docker-compose.yaml`의 호스트 마운트 경로 `datas/cairn/` 아래에는 이 체크아웃의 DB 파일이 없었다.

실제 모듈은 `cairn/src/cairn/` 아래에 있다. DB와 투영은 `server/db.py`, `server/product_db.py`, `server/finding_projection.py`에 있다. 프런트엔드는 `cairn/frontend/`, 기존 시험은 `cairn/tests/`에 있다. 런타임 파일 `dispatcher/runtime/local_backend.py`와 `dispatcher/runtime/step_recovery.py`의 위치도 확인했지만 실행하지 않았다.

## 실행한 검증

| 구분 | 결과 | 확인한 범위 |
|---|---|---|
| 가이드 검증기 | 통과, 종료 코드 0 | 스키마 사례 20개와 Rabbit 원본 파일 43개 해시. 잠금 목록의 다른 저장소 파일 20개는 비교하지 않았다. |
| 선택 제품 시험 | 35 통과, 실패·건너뜀 0 | SQLite 이행, Rabbit 자체 로그인, Execute 출력 검증기의 Goal 완료 필드 거부, 합성 Fact·Finding 저장과 투영을 확인했다. 원본 34개와 [합성 투영 시험](../../cairn/tests/test_cairn_y_product_integration.py) 1개다. |
| B0 빠른 기준선 | 92 통과, 1 실패, 건너뜀 0 | 가이드 `07`의 세 명령을 네트워크 차단 상태에서 실행했다. parser와 기존 시험 oracle 충돌 1건 외에는 통과했다. |
| B1 mock subprocess | 7 통과, 실패·건너뜀 0 | 결정적 mock child를 사용한 Decide→Execute 기준선이다. 실제 모델과 Docker daemon은 사용하지 않았다. |
| B2 local process | 25 통과, 실패·건너뜀 0 | macOS에서 기존 local backend와 process 관련 시험을 실행했다. Windows 결과가 아니다. |
| 프런트엔드 빌드 | 통과, 종료 코드 0 | 임시 사본에서 `npm ci --ignore-scripts --no-audit --no-fund` 후 네트워크 차단 상태로 `VITE_OUT_DIR`를 임시 경로에 지정해 `npm --offline run build`를 실행했다. `index.html` 생성을 확인했다. 500 kB 초과 청크 경고가 있었다. 브라우저 검증은 하지 않았다. |

가이드 검사와 제품 시험은 별개다. 가이드 검증기는 제품 시험을 실행하지 않는다. 문서 검사와 제품/빌드에 필요한 패키지는 처음에 오프라인 캐시를 시도했다. 누락 패키지를 레지스트리에서 받아 격리된 환경을 준비한 뒤, 검증과 빌드에서는 네트워크를 차단했다. Python은 `cairn/uv.lock`, 프런트엔드는 `cairn/frontend/package-lock.json`을 사용했다. 의존성 파일은 바꾸지 않았다.

### 제품 시험 재실행

저장소 루트에서 실행한다. `uv sync`는 캐시에 없는 잠금 패키지를 내려받을 수 있다. 이미 캐시가 준비됐다면 `--offline`을 더한다. 아래 시험에는 서버 프로세스, worker, Docker daemon, 외부 계정이 필요하지 않다.

```sh
scratch=$(mktemp -d)
mkdir -p "$scratch/home"
UV_PROJECT_ENVIRONMENT="$scratch/venv" uv sync --project cairn --frozen \
  --no-build --python 3.12 --group dev --no-install-project
sandbox-exec -p '(version 1) (allow default) (deny network*)' \
  env -i HOME="$scratch/home" PATH=/usr/bin:/bin TMPDIR="$scratch" \
  PYTHONPATH="$PWD/cairn/src" PYTHONDONTWRITEBYTECODE=1 \
  PYTHONNOUSERSITE=1 PYTEST_DISABLE_PLUGIN_AUTOLOAD=1 \
  "$scratch/venv/bin/python" -m pytest -q -p no:cacheprovider \
  --basetemp "$scratch/pytest" \
  cairn/tests/cairn_y_core/test_db_migrations.py \
  cairn/tests/test_auth_router.py \
  cairn/tests/test_goal_completion_guard.py \
  cairn/tests/test_cairn_y_product_integration.py
```

원본에서는 같은 네 파일을 두 묶음으로 실행해 29개와 5개가 통과했다. 가이드 검증기는 ZIP을 푼 디렉터리에서 `tools/requirements-docs.txt`의 `jsonschema==4.26.0`을 사용해 `python -I tools/validate_guide.py --repository-checkout "Rabbit0007/Rabbit=/Users/sehun/Projects/Rabbit"`로 실행했다.

## 원본 기준선 실패

`cairn/tests/cairn_y_core/test_contracts_and_drivers.py::test_parse_json_output_prefers_final_fenced_payload_over_prose_object`는 B0와 독립 재실행에서 모두 실패했다. 시험은 fenced JSON 앞의 prose에 `{}`가 있어도 fenced payload를 선택해야 한다고 요구한다. `cairn/dispatcher/output_parser.py::extract_json_object`는 fence 바깥의 `{`, `[`, 또는 `}`를 `ambiguous JSON outside response fence`로 거부한다. 두 파일은 원본 SHA와 같다.

R0에서는 parser 또는 시험을 바꾸지 않았다. strict fail-closed 정책과 호환 parser 중 어느 쪽이 canonical인지 PR-02 전에 결정해야 한다. 테스트를 통과시키기 위해 assertion을 약화하지 않았다.

## 투영과 독립 검증

새 시험은 패킷이나 근거를 넣지 않은 합성 Finding의 투영 행에도 `status=confirmed`가 저장되는 것을 확인한다. 연결된 Fact는 `origin`이며 producer Step과 proof packet은 없다. 이 상태는 기존 보고용 분류이지 독립 검증 결과가 아니다. 가이드 `03`의 §6, `06`의 PR-04, `07`의 R-AC-08은 이 구분에 일치한다. 원본과 가이드의 차이는 구현 차이다. 가이드와 기존 API 또는 DB를 수정하지 않았다. 이 조사로 가이드 전체의 의미상 계약 일치까지 입증하지는 않았다.

## 실행하지 않은 항목

- `not_run`: 실제 브라우저 화면과 전체 제품 suite. B0/B1/B2의 가이드 지정 파일은 실행했다.
- `not_run`: 기존 사용자 DB 스키마·이행, Windows native와 Windows process tree 종료, 실제 Pi/Daybreak 또는 다른 provider, 실제 대상 로그인, Burp MCP, Docker daemon.
- `not_run`: v0.2 제품 수용 항목 전체 통과 판정. stale write, 중간 Fact와 finish 분리, 불확실한 외부 효과의 재실행 방지, cleanup 분리, 독립 검증 상태는 이 기준선으로 보장하지 않는다.

작업에는 시험과 기록만 추가했다. 런타임, 잠금 파일, 설정, 기존 데이터는 변경하지 않았다. 상세 환경은 [환경 보고서](environment_report.json), 단계별 상태는 [PR 진행표](pr_progress.md)에 있다.
