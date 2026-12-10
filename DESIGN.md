# Rabbit — 설계 원칙

## 핵심 목표

**기능(통제)은 최소로, 공격력은 최대로.**

## 아키텍처 (현재)

- 단일 모델: DeepSeek Flash (Decide/Execute 통일)
- Bounded 컨텍스트: 관련성 기반 128KB (전체 그래프 덤프 금지)
- 구조적 Fact: test_result가 kind에 반영 (not_observed → negative_result)
- Artifact 저장: 500자 초과 description은 artifact로 저장, 그래프 경량화
- Finding 모델: type/severity/evidence/location 구조화
- Goal 모드: CTF (flag 충족 시 종료) / PENTEST (exhaustive 커버리지)
- 병렬 실행: max_workers 워커 동시 실행 (환경변수로 조정 가능)

## 운영

- 결정: 관련성 랭킹된 bounded 컨텍스트 (사이클이 늘어도 일정)
- 실행: 원시 출력을 artifact로 저장, Fact는 포인터만
- Execute 1800s: pentest scans routinely take 10-20 minutes. The timeout is a backstop against hangs, not a performance target. The lease is renewed by heartbeat during execution.
- 결과: 구조적 의미 보존 (kind, test_result, finding)
