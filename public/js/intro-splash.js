(function () {
  var intro = document.getElementById('codentraIntro');
  if (!intro) return;

  var reducedMotion = window.matchMedia && window.matchMedia('(prefers-reduced-motion: reduce)').matches;
  var alreadySeen = false;
  try {
    alreadySeen = window.sessionStorage.getItem('codentra_intro_seen') === '1';
  } catch (error) {}

  if (reducedMotion || alreadySeen) {
    intro.hidden = true;
    return;
  }

  try {
    window.sessionStorage.setItem('codentra_intro_seen', '1');
  } catch (error) {}

  document.body.classList.add('intro-lock');
  var startedAt = Date.now();
  var closing = false;

  function closeIntro() {
    if (closing) return;
    closing = true;
    var remaining = Math.max(0, 1050 - (Date.now() - startedAt));
    window.setTimeout(function () {
      intro.classList.add('is-closing');
      window.setTimeout(function () {
        intro.hidden = true;
        document.body.classList.remove('intro-lock');
      }, 950);
    }, remaining);
  }

  if (document.readyState === 'complete') {
    closeIntro();
  } else {
    window.addEventListener('load', closeIntro, { once: true });
  }

  // Never hold the customer longer than a short welcome moment on a slow connection.
  window.setTimeout(closeIntro, 2300);
})();
