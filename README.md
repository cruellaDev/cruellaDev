## Hi there, I am Jiwon Lee👋

<!--
**cruellaDev/cruellaDev** is a ✨ _special_ ✨ repository because its `README.md` (this file) appears on your GitHub profile.

Here are some ideas to get you started:

- 🔭 I’m currently working on ...
- 🌱 I’m currently learning ...
- 👯 I’m looking to collaborate on ...
- 🤔 I’m looking for help with ...
- 💬 Ask me about ...
- 📫 How to reach me: ...
- 😄 Pronouns: ...
- ⚡ Fun fact: ...
-->

### 📈 GitHub Stats
<p align="center">
  <img
    height="180"
    src="https://github-readme-stats.shion.dev/api?username=cruellaDev&show_icons=true&theme=radical"
  />
  <img
    height="180"
    src="https://github-readme-stats.shion.dev/api/top-langs/?username=cruellaDev&layout=compact&langs_count=8&card_width=320&theme=radical"
  />
</p>

---

### 🛠️ Languages and Tools
<p align="center">
  <img src="https://img.shields.io/badge/java-007396?style=for-the-badge&logo=OpenJDK&logoColor=white">
  <img src="https://img.shields.io/badge/Kotlin-5737A9?style=for-the-badge&logo=kotlin&logoColor=white">
  <img src="https://img.shields.io/badge/Spring-6DB33F?style=for-the-badge&logo=Spring&logoColor=white">
  <img src="https://img.shields.io/badge/JavaScript-F7DF1E?style=for-the-badge&logo=JavaScript&logoColor=white">
  <img src="https://img.shields.io/badge/TypeScript-007ACC?style=for-the-badge&logo=typescript&logoColor=white">
  <img src="https://img.shields.io/badge/nestjs-%23E0234E.svg?style=for-the-badge&logo=nestjs&logoColor=white">
  <!-- <img src="https://img.shields.io/badge/Python-3776AB?style=for-the-badge&logo=Python&logoColor=white"> -->
  <img src="https://img.shields.io/badge/React-61DAFB?style=for-the-badge&logo=React&logoColor=white">
  <img src="https://img.shields.io/badge/PostgreSQL-4169E1?style=for-the-badge&logo=postgresql&logoColor=white">
  <img src="https://img.shields.io/badge/MongoDB-47A248?style=for-the-badge&logo=mongodb&logoColor=white">
  <img src="https://img.shields.io/badge/MySQL-4479A1?style=for-the-badge&logo=MySQL&logoColor=white">
  <img src="https://img.shields.io/badge/-Kafka-231F20?style=for-the-badge&logo=apache-kafka&logoColor=white">
</p>

---

### 🚀 Badges

<a href="https://hhpluscertificateofcompletion.oopy.io/">
  <img src="https://static.spartacodingclub.kr/hanghae99/plus/completion/badge_brown.svg" />
</a>

<a href="https://hhpluscertificateofcompletion.oopy.io/">
  <img src="https://static.spartacodingclub.kr/hanghae99/plus/completion/badge_black.svg" />
</a>

---

### Open Source Contributions

**Spring for Apache Kafka** — [Fix stuck nack pause after cooperative rebalance](https://github.com/spring-projects/spring-kafka/commit/34e2393dbc27d578808c5bc87e1373b349f12d10)

- Identified a Kafka consumer liveness issue triggered by overlapping `nack()` calls and cooperative rebalancing.
- Contributed a fix for partition pause ownership and regression tests.
- **Accepted upstream**, with fixes applied to `main`, `4.1.x`, and `4.0.x`.

**기여 내용**

Spring Kafka의 배치 메시지 처리 과정에서 Acknowledgment.nack()과 Cooperative Rebalance가 겹칠 경우, 특정 파티션의 메시지 소비가 영구적으로 중단될 수 있는 문제를 분석하고 수정했습니다.

원인을 분석하는 과정에서 `Acknowledgment.nack()`으로 인한 일시 중지와 Cooperative Rebalance가 겹칠 때, Spring Kafka 내부의 `pausedForNack` 상태 관리에 문제가 발생할 수 있음을 확인했습니다.

기존 구현에서는 중첩된 `nack()` 호출로 인해 이전에 일시 중지한 파티션이 재개 대상에서 누락될 수 있었습니다.

이를 해결하기 위해 기존 nack이 소유한 파티션의 pause 상태를 보존하고, 리밸런싱 중 새롭게 할당된 파티션도 활성 nack 대기 상태에 포함하도록 수정했습니다. Mockito 및 Embedded Kafka를 활용해 수정 전후 동작을 검증했습니다.

**해당 수정안은 Spring Kafka 메인테이너에 의해 공식 저장소에 반영되었으며, `main`, `4.1.x`, `4.0.x` 브랜치에 적용되었습니다.**

[Original PR #4980](https://github.com/spring-projects/spring-kafka/pull/4980) · [Upstream Commit](https://github.com/spring-projects/spring-kafka/commit/34e2393dbc27d578808c5bc87e1373b349f12d10)


