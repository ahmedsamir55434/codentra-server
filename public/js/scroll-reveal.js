(function () {
  var reducedMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  var revealSelector = [
    '.brand-hero-copy',
    '.brand-hero .hero-visual',
    '.offerings-heading',
    '.offering-card',
    '.subscription-spotlight',
    '.trust-strip-intro',
    '.trust-signal',
    '.phase2-rail-inner',
    '.projects-section .section-head',
    '.market-filter-bar',
    '.market-project-card',
    '.main-footer'
  ].join(',');
  var elements = document.querySelectorAll(revealSelector);

  if (!elements.length) return;

  document.documentElement.classList.add('has-scroll-reveal');

  elements.forEach(function (element, index) {
    var siblingIndex = element.parentElement ? Array.prototype.indexOf.call(element.parentElement.children, element) : index;
    var delay = Math.min(Math.max(siblingIndex, 0), 4) * 70;
    element.classList.add('scroll-reveal');
    element.style.setProperty('--reveal-delay', delay + 'ms');
  });

  function revealAll() {
    elements.forEach(function (element) {
      element.classList.add('is-revealed');
    });
  }

  if (reducedMotion || !('IntersectionObserver' in window)) {
    revealAll();
  } else {
    var observer = new IntersectionObserver(function (entries) {
      entries.forEach(function (entry) {
        if (!entry.isIntersecting) return;
        entry.target.classList.add('is-revealed');
        observer.unobserve(entry.target);
      });
    }, { threshold: 0.12, rootMargin: '0px 0px -8% 0px' });

    elements.forEach(function (element) {
      observer.observe(element);
    });
  }

  var heroVisual = document.querySelector('.brand-hero .hero-visual');
  if (!heroVisual || reducedMotion) return;

  heroVisual.classList.add('scroll-parallax');
  var ticking = false;

  function updateParallax() {
    var rect = heroVisual.getBoundingClientRect();
    var viewportCenter = window.innerHeight * .5;
    var elementCenter = rect.top + rect.height * .5;
    var normalized = (viewportCenter - elementCenter) / Math.max(window.innerHeight, 1);
    var shift = Math.max(-18, Math.min(18, normalized * 28));
    heroVisual.style.setProperty('--scroll-shift', shift.toFixed(2) + 'px');
    heroVisual.style.setProperty('--scroll-shift-mobile', (shift * .55).toFixed(2) + 'px');
    ticking = false;
  }

  function requestParallaxUpdate() {
    if (ticking) return;
    ticking = true;
    window.requestAnimationFrame(updateParallax);
  }

  updateParallax();
  window.addEventListener('scroll', requestParallaxUpdate, { passive: true });
  window.addEventListener('resize', requestParallaxUpdate, { passive: true });
})();
