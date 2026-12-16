---
stage: Orbit
group: Context Systems
info: To determine the technical writer assigned to the Stage/Group associated with this page, see https://handbook.gitlab.com/handbook/product/ux/technical-writing/#assignments
description: 에이전트에 GitLab 데이터와 코드의 그래프를 제공하여, 에이전트가 변경 사항, 파이프라인, 보안, 코드 구조에 대한 질문에 답할 수 있도록 합니다.
title: GitLab Orbit
layout: landing
---

AI 에이전트를 위한 소프트웨어 라이프사이클 컨텍스트 그래프
{.product-hero-title}

{{< details >}}

- 티어: [Premium, Ultimate](https://docs.gitlab.com/subscriptions/gitlab_orbit_credit_usage/#trials-and-purchases)
- 제공: GitLab.com, GitLab Self-Managed, GitLab Dedicated

{{< /details >}}

<section class="product-landing product-hero">

GitLab Orbit은 에이전트에 GitLab 데이터와 코드의 그래프를 제공합니다.
머지 리퀘스트를 리뷰할 때, 파이프라인이 실패할 때, 새로운 CVE가 나올 때마다 에이전트가 그래프를 쿼리하고
추측이 아닌 근거를 바탕으로 답변합니다.
{.product-hero-lead}

[퀵스타트](quickstart.md) [{{< icon name="play" >}} 2분 만에 살펴보는 GitLab Orbit 영상 보기](https://www.youtube.com/watch?v=dKaPp-TWd_o)
{.product-hero-actions}

<!-- Video published on 2026-09-03 -->

</section>

- {{< icon name="connected" >}}[에이전트 연결](agents/_index.md)<br>GitLab Duo에서 GitLab Orbit을 사용하거나, CLI 또는 MCP로 원하는 에이전트를 연결합니다.
- {{< icon name="search" >}}[그래프 쿼리 실행](queries/_index.md)<br>여러 번의 API 호출 대신 하나의 그래프 쿼리를 보내고, 직접 걸러내야 하는 방대한 JSON 대신 행 단위 결과를 받습니다.
- {{< icon name="lock" >}}[액세스 및 권한 검토](security.md#how-gitlab-orbit-enforces-access)<br>GitLab Orbit은 모든 답변을 사용자의 GitLab 권한에 따라 필터링합니다.
{.product-cards .product-cards-icons}

## 프롬프트 예시 {#prompt-examples}

- {{< icon name="merge-request" >}}[근거를 바탕으로 머지 리퀘스트 리뷰](prompt-examples.md#review-a-merge-request-with-proof)<br>이 머지 리퀘스트는 어떤 코드와 프로젝트에 영향을 줍니까? 각 결과에는 이를 보여 주는 그래프 결과가 함께 제공됩니다.
- {{< icon name="shield" >}}[여러 프로젝트에 걸친 취약점 수정](prompt-examples.md#fix-a-vulnerability-across-every-affected-project)<br>내 그룹의 어떤 프로젝트가 이 CVE의 영향을 받으며, 어떤 수정 사항이 프로덕션에 반영되었습니까?
- {{< icon name="issue-type-incident" >}}[프로덕션 인시던트 대응](prompt-examples.md#respond-to-a-production-incident)<br>이번 주에 실패한 컴포넌트와 해당 컴포넌트가 호출하는 코드에 대한 어떤 변경 사항이 프로덕션에 반영되었습니까?
- {{< icon name="code" >}}[공유 코드를 안전하게 변경](prompt-examples.md#change-shared-code-safely)<br>이 기본 클래스를 상속하는 클래스는 무엇이며, 내가 변경하는 메서드를 호출하는 것은 무엇입니까?
{.product-cards .product-cards-2 .product-cards-icons}

더 많은 예시는 [프롬프트 예시](prompt-examples.md)를 참조하십시오.

## GitLab Orbit 정보 {#about-gitlab-orbit}

- <img src="img/orbit-video-how-it-works-v19_6.png" alt="아키텍처 개요를 다루는 GitLab Orbit 작동 방식 영상의 썸네일." width="640" height="360">[GitLab Orbit 작동 방식](https://www.youtube.com/watch?v=YtPc8kOmyi0)<br>GitLab Orbit의 아키텍처 개요: GitLab 데이터와 코드를 인덱싱하는 방식과 사용자의 권한으로 쿼리에 답변하는 방식을 설명합니다.
- <img src="img/orbit-video-deep-dive-v19_6.png" alt="GitLab Orbit 기술 심층 분석 영상의 썸네일." width="640" height="360">[기술 심층 분석](https://www.youtube.com/watch?v=wddpf0rDGnA)<br>GitLab Orbit 컨텍스트 그래프의 스키마, 인덱싱, 쿼리 엔진에 대한 기술 심층 분석입니다.
{.product-cards .product-cards-2 .product-video-cards}

<!-- Videos published on 2026-07-06 and 2026-06-26 -->

- [GitLab Self-Managed 설정](https://docs.gitlab.com/orbit/self-managed/orbit-setup/)<br>Kubernetes에 GitLab Orbit을 설치하고, GitLab을 연결한 다음, 첫 번째 그룹을 인덱싱합니다.
- [로드맵 보기](https://gitlaborbit.dev/next)<br>GitLab Orbit 팀이 다음에 계획 중인 작업을 공개 GitLab Orbit 로드맵에서 확인합니다.
{.product-cards .product-cards-2}

<style>
/* Product landing page. Visual wrappers only, with GitLab UI design tokens; the content above is Markdown. */
/* Page title: the standard H1, with the GitLab Orbit logo after it. */
body:has(.product-landing) h1#skipTarget {
  display: flex;
  align-items: center;
  gap: var(--gl-spacing-scale-4);
}
body:has(.product-landing) h1#skipTarget::after {
  content: "";
  flex: none;
  width: 40px;
  height: 40px;
  background: URL("img/orbit-logo-v19_6.svg") center / contain no-repeat;
}
body:has(.product-landing) .docs-content .language-plaintext {
  white-space: pre-wrap;
  overflow-wrap: anywhere;
}

/* Hero: tagline, lead, and actions, with no panel. */
.docs-content .product-hero {
  margin: var(--gl-spacing-scale-5) 0 var(--gl-spacing-scale-6);
}
.docs-content .product-hero p { margin: 0; }
/* Tagline: directly under the page title, smaller than a heading. */
.docs-content .product-hero-title {
  margin: calc(-1 * var(--gl-spacing-scale-4)) 0 var(--gl-spacing-scale-5);
  font-size: 1.125rem;
  line-height: 1.4;
  font-weight: 400;
  color: var(--gl-text-color-subtle);
}
.docs-content .product-hero-lead {
  max-width: 68ch;
}
.docs-content .product-hero-actions {
  display: flex;
  flex-wrap: wrap;
  gap: var(--gl-spacing-scale-3);
  margin: var(--gl-spacing-scale-5) 0 var(--gl-spacing-scale-6) !important;
}
/* Same metrics and tokens as .btn.gl-button.btn-md: 2rem tall, 0.875rem text, 8px radius. */
.docs-content .product-hero-actions a {
  display: inline-flex;
  align-items: center;
  justify-content: center;
  gap: var(--gl-spacing-scale-2);
  min-height: 2rem;
  padding: 0 var(--gl-spacing-scale-4);
  border: 1px solid transparent;
  border-radius: 8px;
  font-size: var(--gl-font-size-md);
  line-height: 1rem;
  font-weight: 400;
  text-decoration: none !important;
  transition: color 0.15s ease-in-out, background-color 0.15s ease-in-out, border-color 0.15s ease-in-out;
}
.docs-content .product-hero-actions a:first-child {
  background-color: var(--gl-button-confirm-primary-background-color-default);
  border-color: var(--gl-button-confirm-primary-border-color-default);
  color: var(--gl-button-confirm-primary-foreground-color-default) !important;
}
.docs-content .product-hero-actions a:first-child:hover {
  background-color: var(--gl-button-confirm-primary-background-color-hover);
  border-color: var(--gl-button-confirm-primary-border-color-hover);
  color: var(--gl-button-confirm-primary-foreground-color-hover) !important;
}
.docs-content .product-hero-actions a:not(:first-child) {
  background-color: var(--gl-button-default-primary-background-color-default);
  border-color: var(--gl-button-default-primary-border-color-default);
  color: var(--gl-button-default-primary-foreground-color-default) !important;
}
.docs-content .product-hero-actions a:not(:first-child):hover {
  background-color: var(--gl-button-default-primary-background-color-hover);
  border-color: var(--gl-button-default-primary-border-color-hover);
  color: var(--gl-button-default-primary-foreground-color-hover) !important;
}
.docs-content .product-hero-actions a span { display: inline-flex; }
.docs-content .product-hero-actions a svg {
  width: 1rem;
  height: 1rem;
  fill: currentColor;
}
/* The site nudges its external-link icon down for inline text; the button already centers it. */
.docs-content .product-hero-actions a::after { top: 0 !important; }

/* Value cards: a GitLab icon in a tinted badge above the title. */
.docs-content ul.product-cards-icons > li > span:first-child {
  display: flex;
  align-items: center;
  justify-content: center;
  width: 2.25rem;
  height: 2.25rem;
  margin: 0 auto var(--gl-spacing-scale-4);
  border-radius: var(--gl-border-radius-lg);
  background-color: color-mix(in srgb, currentColor 12%, transparent);
  color: var(--gl-color-purple-600);
}
.gl-dark .docs-content ul.product-cards-icons > li > span:first-child { color: var(--gl-color-purple-300); }
.docs-content ul.product-cards-icons > li > span:first-child svg {
  width: 1.25rem;
  height: 1.25rem;
  fill: currentColor;
}

/* Video cards: the thumbnail fills the top of the card, edge to edge, clipped to the card's rounded corners. */
.docs-content ul.product-video-cards > li { overflow: hidden; }
.docs-content ul.product-video-cards > li > img {
  display: block;
  width: calc(100% + 2.5rem);
  max-width: none;
  margin: -1.25rem -1.25rem var(--gl-spacing-scale-4);
  padding: 0;
  border: 0;
  border-radius: 0;
  aspect-ratio: 16 / 9;
  object-fit: cover;
}

/* Cards: same metrics as the cards shortcode (.card-body.card.gl-rounded-lg): 1.25rem padding, 8px radius, neutral-100 border, subtle hover. */
.docs-content ul.product-cards {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(13rem, 1fr));
  gap: 1.25rem;
  margin: 0 0 var(--gl-spacing-scale-6);
  padding: 0;
  list-style: none;
}
/* Two-card grids: at most two per row, one per row when the content area is narrow. */
.docs-content ul.product-cards-2 { grid-template-columns: repeat(auto-fit, minmax(max(16rem, calc((100% - 1.25rem) / 2)), 1fr)); }
.docs-content ul.product-cards > li {
  position: relative;
  margin: 0;
  padding: 1.25rem;
  border: 1px solid var(--gl-color-neutral-100);
  border-radius: var(--gl-border-radius-lg);
  background-color: var(--gl-background-color-default);
  color: var(--gl-text-color-default);
  line-height: 1.5rem;
  transition: all 0.2s cubic-bezier(0.22, 0.61, 0.36, 1);
}
.docs-content ul.product-cards > li:hover { background-color: var(--gl-background-color-subtle); }
.docs-content ul.product-cards > li > a {
  display: inline-block;
  padding-bottom: var(--gl-spacing-scale-3);
  font-weight: 600;
  color: var(--gl-text-color-default) !important;
  text-decoration: none !important;
}
.docs-content ul.product-cards > li > a::before {
  content: "";
  position: absolute;
  inset: 0;
  border-radius: inherit;
}
/* Capitalised CSS function on purpose: markdownlint MD044 reads the lowercase form as the proper name URL. */
.docs-content ul.product-cards > li > a::after {
  /* A word joiner, with the arrow drawn in the inline padding, so the arrow never wraps away from the last word. */
  content: "\2060";
  position: relative;
  left: -0.25rem;
  padding-left: 1rem;
  margin-left: 0.25rem;
  mask: URL("data:image/svg+xml,%3Csvg xmlns='http://www.w3.org/2000/svg' viewBox='0 0 16 16'%3E%3Cpath d='M10.159%2010.72a.75.75%200%201%200%201.06%201.06l3.25-3.25L15%208l-.53-.53-3.25-3.25a.75.75%200%200%200-1.061%201.06l1.97%201.97H1.75a.75.75%200%201%200%200%201.5h10.379l-1.97%201.97z'/%3E%3C/svg%3E") center no-repeat;
  mask-size: 1rem 1rem;
  background-color: transparent;
  transition: all 0.2s cubic-bezier(0.22, 0.61, 0.36, 1);
}
.docs-content ul.product-cards > li:hover > a::after {
  left: 0.25rem;
  background-color: var(--gl-text-color-default);
}
/* Links outside GitLab.com get the site's external-link icon instead of the arrow. A larger offset keeps a gap while the icon sits half a width to the left; it still slides right on hover. */
.docs-content ul.product-cards > li > a[href^="http"]:not([href*="GitLab.com" i])::after {
  left: 0;
}
.docs-content ul.product-cards > li:hover > a[href^="http"]:not([href*="GitLab.com" i])::after {
  left: var(--gl-spacing-scale-3);
}
</style>
