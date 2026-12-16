# Spring for Apache Kafka — Cooperative Rebalance 중 nack pause 상태 유실 수정

[← GitHub Profile](../../README.md)

**Jiwon Lee (@cruellaDev) · Open Source Contribution · 2026.11**

| 항목 | 내용 |
| --- | --- |
| 프로젝트 | [Spring for Apache Kafka](https://github.com/spring-projects/spring-kafka) |
| 분류 | Consumer liveness / batch acknowledgment / cooperative rebalance |
| 기여 범위 | 결함 재현, 원인 분석, 수정안 구현, 회귀 테스트 작성 |
| 결과 | **Accepted upstream** — main, 4.1.x, 4.0.x |
| 원본 PR | [#4980 — Fix stuck nack pause after cooperative rebalance](https://github.com/spring-projects/spring-kafka/pull/4980) |
| 공식 반영 커밋 | [34e2393](https://github.com/spring-projects/spring-kafka/commit/34e2393dbc27d578808c5bc87e1373b349f12d10) |

## English Summary

Identified a consumer liveness defect in Spring Kafka batch acknowledgment handling: when cooperative rebalancing introduces a partition during an active `nack(index, sleep)` interval, the new partition can receive records prematurely. An overlapping nack can then drop a previously paused partition from the container's internal pause ownership set, preventing it from resuming after the sleep expires.

I contributed a two-part fix preserving existing nack-owned pauses and including newly assigned partitions in the active nack pause scope. I validated the behavior with a deterministic Mockito consumer simulation and local Embedded Kafka scenarios. The upstream maintainer integrated the production changes in a separate commit and refactored the regression coverage into two mock-consumer tests. The fix and official tests are present on `main`, `4.1.x`, and `4.0.x`.

## 1. 문제 정의

배치 메시지를 처리하는 Spring Kafka 리스너에서 `Acknowledgment.nack(index, sleep)`을 호출하면, 처리 실패 지점 이후의 레코드를 다시 전달할 수 있도록 seek하고 일정 시간 소비를 일시 중지합니다. 컨테이너는 그 기간에도 poll을 수행할 수 있으며, 대기 시간이 종료되면 nack으로 일시 중지한 파티션을 재개해야 합니다.

Cooperative Rebalance는 기존 할당을 모두 해제하지 않고 필요한 파티션만 점진적으로 이동할 수 있습니다. 따라서 nack 대기 중에도 기존 파티션을 유지한 채 새로운 파티션이 할당되는 상황이 발생합니다.

문제는 이 두 동작이 겹칠 때 Kafka consumer의 실제 pause 상태와 Spring Kafka 컨테이너가 추적하는 pause 상태가 불일치한다는 점입니다. 이후 nack 대기가 끝나도 일부 파티션이 재개되지 않아 해당 파티션의 메시지 소비가 지속적으로 중단될 수 있습니다.

이는 메시지 유실을 입증한 문제가 아니라, 소비가 진행되어야 하는 조건에서도 진행되지 않는 **liveness 결함**입니다. 새 메시지가 쌓이면 해당 파티션의 consumer lag가 증가할 수 있습니다.

## 2. 재현 조건 및 상태 전이

- 같은 consumer group의 두 컨슈머 C1, C2
- `CooperativeStickyAssignor`, batch listener, manual acknowledgment
- 양의 sleep duration을 사용하는 `nack(0, sleep)`
- 기존 파티션 A가 revoke되지 않은 채 신규 파티션 B가 C1에 할당
- 첫 번째 nack 대기 중 B의 메시지가 전달되고 두 번째 nack이 발생

아래 표에서 `consumer.paused()`는 consumer의 실제 pause 집합이고, `pausedForNack`은 컨테이너가 nack 때문에 중지했다고 추적하는 집합입니다. 다른 pause 사유가 없는 단순화된 재현 시나리오입니다.

| 단계 | C1 할당 | 실제 pause | nack 추적 | 관측되는 동작 |
| --- | --- | --- | --- | --- |
| 최초 할당 | A | ∅ | ∅ | A 소비 |
| 첫 번째 nack | A | A | A | A 일시 중지 |
| Cooperative assignment | A, B | A | A | B는 대기 중에도 소비 가능 |
| B의 두 번째 nack | A, B | A, B | B | A에 대한 nack 추적 유실 |
| 마지막 sleep 종료 | A, B | A | ∅ | B만 resume, A는 계속 pause |

```mermaid
flowchart TD
    S["C1: A 소비 / C2: B 소비"] --> N["C1: A nack → A pause"]
    N --> R["Cooperative assignment: C1에 B 추가, A 유지"]
    R --> OLD["수정 전: B가 pause 범위 밖에 있음"]
    R --> NEW["수정 후: B도 active nack 범위에 포함"]
    OLD --> N2["B 레코드 전달 → 두 번째 nack"]
    N2 --> LOST["이미 pause된 A를 추적 집합에서 제거"]
    LOST --> WAKE["sleep 종료: B만 resume"]
    WAKE --> STUCK["A는 pause 상태에 남음"]
    NEW --> SAFE["기존 nack 소유 A 보존 / 신규 B pause"]
    SAFE --> END["sleep 종료: nack 소유 A와 B resume"]
```

수정 후 흐름은 다른 사유의 pause가 없는 경우를 나타냅니다. 다른 사유로 이미 일시 중지된 파티션은 nack이 임의로 소유하거나 재개하지 않아야 합니다.

## 3. 원인 분석

수정 대상은 `KafkaMessageListenerContainer.java` 내부의 두 메서드입니다.

### 3.1 기존 nack pause 소유권 유실 — `pauseForNackSleep()`

기존 구현은 현재 할당된 파티션을 `pausedForNack`에 추가한 후, `consumer.paused()`에 속한 모든 파티션을 제거했습니다. 다른 목적으로 이미 중지된 파티션을 nack이 임의로 resume하지 않으려는 동작이지만, 이전 nack이 직접 중지한 파티션까지 구분 없이 제외했습니다.

두 번째 nack 시점에 A는 이미 실제 pause 상태이므로 추적 집합에서 사라집니다. 이후 sleep 종료 시 추적 집합에 남은 B만 재개되고 A는 consumer의 pause 상태에 남습니다.

### 3.2 신규 할당 파티션의 pause 범위 누락 — `repauseIfNeeded()`

기존 구현은 리밸런싱 후 기존에 추적하던 nack pause를 다시 적용하지만, 활성 nack sleep 중 새로 할당된 파티션을 해당 범위에 포함시키지 않았습니다.

따라서 B가 대기 중에 레코드를 수신할 수 있고, 그 처리 과정에서 추가 nack이 발생하면 첫 번째 결함과 결합됩니다.

두 결함은 각각 독립적으로 검증할 필요가 있습니다. 신규 할당을 올바르게 pause하더라도 이미 가져온 배치에서 중첩 nack이 발생할 수 있기 때문입니다.

## 4. 수정안

기존 public API를 변경하지 않고 pause 소유권 추적을 수정했습니다. 다음은 [공식 커밋의 핵심 변경 부분](https://github.com/spring-projects/spring-kafka/commit/34e2393dbc27d578808c5bc87e1373b349f12d10)에서 발췌한 diff입니다. 주변 코드는 생략했습니다.

### 4.1 기존 nack이 소유한 pause 보존

```diff
 Set<TopicPartition> alreadyPaused = this.consumer.paused();
+Set<TopicPartition> pausedForOtherReasons = new HashSet<>(alreadyPaused);
+pausedForOtherReasons.removeAll(this.pausedForNack);
 Collection<TopicPartition> assigned = getAssignedPartitions();
 if (assigned != null) {
     this.pausedForNack.addAll(assigned);
 }
-this.pausedForNack.removeAll(alreadyPaused);
+this.pausedForNack.removeAll(pausedForOtherReasons);
```

실제 pause 집합에서 기존 nack이 소유한 집합을 먼저 제외하여 다른 사유로 중지된 파티션만 구합니다. 새 할당을 포함한 뒤 다른 사유의 pause만 제외하므로 이전 nack이 중지한 A가 재개 대상에서 누락되지 않습니다.

### 4.2 새로 할당된 파티션을 활성 nack 범위에 포함

```diff
+if (ListenerConsumer.this.nackWakeTimeMillis > 0) {
+    Set<TopicPartition> newlyAssignedForNack = new HashSet<>(partitions);
+    newlyAssignedForNack.removeAll(ListenerConsumer.this.consumer.paused());
+    ListenerConsumer.this.pausedForNack.addAll(newlyAssignedForNack);
+}
 if (!ListenerConsumer.this.pausedForNack.isEmpty()) {
     ListenerConsumer.this.consumer.pause(ListenerConsumer.this.pausedForNack);
 }
```

nack sleep이 활성 상태인 경우 신규 할당 파티션 중 이미 pause되어 있지 않은 파티션을 추적 집합에 추가한 후 기존 pause 경로를 사용합니다. 다른 이유로 중지된 파티션은 그대로 둡니다.

### 4.3 유지해야 할 불변 조건

1. 기존 nack이 중지한 파티션은 후속 nack에서 소유권을 잃지 않습니다.
2. 활성 nack sleep 중 신규 할당된, 다른 이유로 중지되어 있지 않은 파티션도 같은 대기 범위에 포함합니다.
3. nack sleep 종료 시 nack이 소유한 pause는 재개되어야 하며, 다른 사유의 pause는 침범하지 않습니다.

## 5. 재현 및 검증

### 5.1 직접 작성한 테스트

원본 [PR #4980의 Files changed](https://github.com/spring-projects/spring-kafka/pull/4980/files)에 제출한 테스트입니다. 두 계층으로 원인과 재현 가능성을 검증했습니다.

| 테스트 클래스 | 검증 방식 | 핵심 검증 |
| --- | --- | --- |
| `NackRebalanceOwnershipTests` | Mockito 기반 consumer 시뮬레이션 | poll 및 cooperative assignment 순서를 제어하고, B의 재전달 이후 A가 pause 집합에서 해제되는지 확인 |
| `CooperativeNackRebalanceTest` | Embedded Kafka KRaft 브로커 | 두 컨슈머의 실제 할당 변화와 원래 파티션의 revoke 여부, 중첩 nack 및 대조 시나리오의 재개·재전달 확인 |
| `NackCooperativeRebalanceIntegrationTests` | `@EmbeddedKafka` | 새 파티션이 기존 sleep 도중 전달되지 않고, sleep 종료 뒤 기존·신규 파티션의 메시지가 모두 전달되는지 확인 |

Mock 테스트는 브로커 rebalance의 비동기 타이밍에 의존하지 않고 결함 경로를 재현하기 위한 것입니다. 실제 브로커 테스트에서는 두 consumer가 각각 파티션을 소유하도록 한 뒤 첫 nack을 수행하고 다른 consumer를 종료하여 cooperative assignment를 유도했습니다. 기존 파티션이 revoke되지 않았는지와 신규 할당이 첫 sleep 중 이루어졌는지를 확인해, 의도한 시나리오가 성립하도록 했습니다.

### 5.2 원본 PR에 기록한 검증 결과

| 검증 항목 | 결과 |
| --- | --- |
| 결함 재현 기준 | Spring Kafka 4.1.2 및 당시 upstream main [32bf49d](https://github.com/spring-projects/spring-kafka/commit/32bf49db97b58606a2f343d6db061d65c78e9f97) |
| Deterministic mock regression — 수정 전 | 8/8 실패 (결함 재현) |
| Deterministic mock regression — 두 수정 적용 후 | 8/8 통과 |
| Embedded Kafka 시나리오 2종 | 수정 전 실패, 두 수정 적용 후 통과 |
| 기존 listener regression suite | 추가 통합 테스트가 작성되기 전 별도 실행에서 599건 통과, 실패·오류·스킵 없음 |

위 수치는 제출 당시 PR 본문에 기록된 검증 결과입니다. 599건은 추가 통합 테스트를 포함한 최종 전체 테스트 실행 결과나 공식 upstream CI 결과를 의미하지 않습니다.

## 6. 공식 반영 및 회귀 테스트

최종적으로 메인테이너가 원본 수정 로직을 별도의 upstream 커밋으로 반영하고, 테스트를 브로커 없이 두 결함을 독립적으로 검증하는 구조로 재정리했습니다.

[공식 NackRebalanceOwnershipTests.java](https://github.com/spring-projects/spring-kafka/blob/34e2393dbc27d578808c5bc87e1373b349f12d10/spring-kafka/src/test/java/org/springframework/kafka/listener/NackRebalanceOwnershipTests.java)

| 공식 테스트 메서드 | 검증 내용 |
| --- | --- |
| `secondNackDuringSleepDoesNotStrandNackPausedPartition()` | 첫 pause가 적용되기 전에 가져온 배치가 sleep 중 다시 nack되는 상황을 시뮬레이션하고, 원래 파티션이 최종적으로 resume되는지 확인 |
| `partitionAssignedDuringNackSleepIsPausedUntilSleepEnds()` | 활성 sleep 중 신규 파티션 할당을 시뮬레이션하고, 할당 직후 기존·신규 파티션이 모두 pause되어 있으며 이후 두 파티션이 resume되는지 확인 |

공식 테스트는 Mockito의 consumer, 제어된 poll 응답, rebalance callback, pause/resume 집합과 latch를 사용합니다. 두 테스트에 공통 consumer 설정을 재사용하며, 500ms nack sleep으로 각 결함을 분리하여 확인합니다.

원본 PR에서 작성한 두 Embedded Kafka 테스트 클래스는 공식 반영 커밋에 포함되지 않았습니다. 공식 커밋에는 재구성된 mock-consumer 테스트 클래스가 포함되었으며, 소스의 Javadoc에 다음 공동 저자 표기가 명시되어 있습니다.

```java
@author Jiwon Lee
@author Soby Chacko
```

### 반영 이력

- **PR 상태:** Closed (직접 Merge된 PR이 아님)
- **반영 방식:** 원본 PR을 참조하는 [별도 upstream 커밋](https://github.com/spring-projects/spring-kafka/commit/34e2393dbc27d578808c5bc87e1373b349f12d10)
- **공식 커밋 Author:** `cruellaDev` (Jiwon Lee)
- **Committer 및 Co-author:** `sobychacko` (Soby Chacko)
- **DCO:** 공식 커밋에 Jiwon Lee의 Signed-off-by 기록
- **반영 브랜치:** 아래 세 브랜치에서 두 production 변경과 공식 회귀 테스트를 확인

| 브랜치 | 수정 코드 | 공식 회귀 테스트 |
| --- | --- | --- |
| main | [Listener container](https://github.com/spring-projects/spring-kafka/blob/main/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java) | [Tests](https://github.com/spring-projects/spring-kafka/blob/main/spring-kafka/src/test/java/org/springframework/kafka/listener/NackRebalanceOwnershipTests.java) |
| 4.1.x | [Listener container](https://github.com/spring-projects/spring-kafka/blob/4.1.x/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java) | [Tests](https://github.com/spring-projects/spring-kafka/blob/4.1.x/spring-kafka/src/test/java/org/springframework/kafka/listener/NackRebalanceOwnershipTests.java) |
| 4.0.x | [Listener container](https://github.com/spring-projects/spring-kafka/blob/4.0.x/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java) | [Tests](https://github.com/spring-projects/spring-kafka/blob/4.0.x/spring-kafka/src/test/java/org/springframework/kafka/listener/NackRebalanceOwnershipTests.java) |

브랜치 반영은 확인했으며, 개별 배포 릴리즈에 포함된 최초 버전은 이 문서에서 확정하지 않습니다.

## 7. 기여의 의미

이 기여는 Kafka consumer의 실제 pause 상태와 프레임워크 내부의 상태 추적을 비교해 메시지 소비가 재개되지 않는 원인을 좁히고, 두 동작의 상호작용을 재현 가능한 테스트로 검증한 사례입니다.

특히 재개 대상에서 빠지는 문제와 신규 할당이 대기 범위를 우회하는 문제를 분리하여 해결했고, 다른 pause 사유를 존중하면서 API 변경 없이 기존 상태 관리를 보완했습니다.

수정 코드뿐 아니라 결함의 재발을 방지하기 위한 회귀 테스트도 공식 저장소에 반영되었다는 점에서 의미가 있습니다.

## References

- [Original Pull Request #4980](https://github.com/spring-projects/spring-kafka/pull/4980)
- [Original PR diff and contributor tests](https://github.com/spring-projects/spring-kafka/pull/4980/files)
- [Contributor fork, submitted head](https://github.com/cruellaDev/spring-kafka/tree/175d6339a92466bc4952c5a5a2b459b92349d54a)
- [Official upstream commit — 34e2393](https://github.com/spring-projects/spring-kafka/commit/34e2393dbc27d578808c5bc87e1373b349f12d10)
- [Official listener implementation at the accepted commit](https://github.com/spring-projects/spring-kafka/blob/34e2393dbc27d578808c5bc87e1373b349f12d10/spring-kafka/src/main/java/org/springframework/kafka/listener/KafkaMessageListenerContainer.java)
- [Official regression tests at the accepted commit](https://github.com/spring-projects/spring-kafka/blob/34e2393dbc27d578808c5bc87e1373b349f12d10/spring-kafka/src/test/java/org/springframework/kafka/listener/NackRebalanceOwnershipTests.java)

[← GitHub Profile](../../README.md)