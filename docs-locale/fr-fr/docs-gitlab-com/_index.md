---
stage: Orbit
group: Context Systems
info: To determine the technical writer assigned to the Stage/Group associated with this page, see https://handbook.gitlab.com/handbook/product/ux/technical-writing/#assignments
description: Donnez à votre agent un graphe de vos données et de votre code GitLab, afin qu'il puisse répondre aux questions sur les modifications, les pipelines, la sécurité et la structure du code.
title: GitLab Orbit
layout: landing
---

Graphe de contexte du cycle de vie logiciel pour les agents IA
{.product-hero-title}

{{< details >}}

- Offre : [Premium, Ultimate](https://docs.gitlab.com/subscriptions/gitlab_orbit_credit_usage/#trials-and-purchases)
- Gestion : GitLab.com, GitLab Auto-géré, GitLab Dedicated

{{< /details >}}

<section class="product-landing product-hero">

GitLab Orbit donne à votre agent un graphe de vos données et de votre code GitLab.
À chaque revue de merge request, pipeline en échec et nouvelle CVE, votre agent interroge le graphe
et répond avec des preuves, pas des suppositions.
{.product-hero-lead}

[Démarrage rapide](quickstart.md) [{{< icon name="play" >}} Regarder GitLab Orbit en deux minutes](https://www.youtube.com/watch?v=dKaPp-TWd_o)
{.product-hero-actions}

<!-- Video published on 2026-09-03 -->

</section>

- {{< icon name="connected" >}}[Connecter votre agent](agents/_index.md)<br>Utilisez GitLab Orbit dans GitLab Duo, ou connectez n'importe quel agent avec la CLI ou MCP.
- {{< icon name="search" >}}[Exécuter une requête de graphe](queries/_index.md)<br>Envoyez une seule requête de graphe à la place de nombreux appels d'API, et obtenez des lignes de résultats, et non des pages de JSON à filtrer.
- {{< icon name="lock" >}}[Examiner l'accès et les autorisations](security.md#how-gitlab-orbit-enforces-access)<br>GitLab Orbit filtre chaque réponse en fonction de vos autorisations GitLab.
{.product-cards .product-cards-icons}

## Exemples de prompts {#prompt-examples}

- {{< icon name="merge-request" >}}[Examiner une merge request avec preuves à l'appui](prompt-examples.md#review-a-merge-request-with-proof)<br>Quel code et quels projets cette merge request affecte-t-elle ? Chaque constat est accompagné du résultat du graphe qui l'établit.
- {{< icon name="shield" >}}[Corriger une vulnérabilité dans plusieurs projets](prompt-examples.md#fix-a-vulnerability-across-every-affected-project)<br>Quels projets de mon groupe cette CVE affecte-t-elle, et quels correctifs ont atteint la production ?
- {{< icon name="issue-type-incident" >}}[Répondre à un incident en production](prompt-examples.md#respond-to-a-production-incident)<br>Quelles modifications du composant défaillant, et du code qu'il appelle, ont atteint la production cette semaine ?
- {{< icon name="code" >}}[Modifier du code partagé en toute sécurité](prompt-examples.md#change-shared-code-safely)<br>Quelles classes héritent de cette classe de base, et qu'est-ce qui appelle la méthode que je modifie ?
{.product-cards .product-cards-2 .product-cards-icons}

Pour d'autres exemples, consultez les [exemples de prompts](prompt-examples.md).

## À propos de GitLab Orbit {#about-gitlab-orbit}

- <img src="img/orbit-video-how-it-works-v19_6.png" alt="Miniature de la vidéo « How GitLab Orbit Works » de GitLab Orbit, une présentation de l'architecture." width="640" height="360">[Fonctionnement de GitLab Orbit](https://www.youtube.com/watch?v=YtPc8kOmyi0)<br>Présentation de l'architecture de GitLab Orbit : comment il indexe vos données et votre code GitLab, et répond aux requêtes avec vos autorisations.
- <img src="img/orbit-video-deep-dive-v19_6.png" alt="Miniature de la vidéo « Technical Deep Dive » de GitLab Orbit." width="640" height="360">[Analyse technique approfondie](https://www.youtube.com/watch?v=wddpf0rDGnA)<br>Une analyse technique approfondie du graphe de contexte de GitLab Orbit : le schéma, l'indexation et le moteur de requêtes.
{.product-cards .product-cards-2 .product-video-cards}

<!-- Videos published on 2026-07-06 and 2026-06-26 -->

- [Configuration de GitLab Auto-géré](https://docs.gitlab.com/orbit/self-managed/orbit-setup/)<br>Installez GitLab Orbit sur Kubernetes, connectez-y GitLab et indexez votre premier groupe.
- [Consulter la feuille de route](https://gitlaborbit.dev/next)<br>Les travaux que l'équipe GitLab Orbit prévoit ensuite, sur la feuille de route publique de GitLab Orbit.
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
