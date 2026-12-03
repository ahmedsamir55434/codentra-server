(function () {
  var pointerQuery = window.matchMedia('(hover: hover) and (pointer: fine)');
  if (!pointerQuery.matches || document.querySelector('.codentra-cursor')) return;

  var cursor = document.createElement('div');
  cursor.className = 'codentra-cursor';
  cursor.setAttribute('aria-hidden', 'true');
  document.body.appendChild(cursor);
  document.body.classList.add('has-codentra-cursor');

  var interactiveSelector = 'a, button, input, textarea, select, summary, [role="button"], .project-card, .offering-card, .trust-signal';
  var x = -100;
  var y = -100;
  var rafId = 0;

  function positionCursor() {
    cursor.style.left = x + 'px';
    cursor.style.top = y + 'px';
    rafId = 0;
  }

  function moveCursor(event) {
    x = event.clientX;
    y = event.clientY;
    cursor.classList.add('is-visible');
    if (!rafId) rafId = window.requestAnimationFrame(positionCursor);
  }

  function updateHover(event) {
    var target = event.target && event.target.closest ? event.target.closest(interactiveSelector) : null;
    cursor.classList.toggle('is-hovering', Boolean(target));
  }

  document.addEventListener('mousemove', moveCursor, { passive: true });
  document.addEventListener('mouseover', updateHover, { passive: true });
  document.addEventListener('mouseout', updateHover, { passive: true });
  document.addEventListener('mousedown', function () {
    cursor.classList.add('is-clicking');
  }, { passive: true });
  document.addEventListener('mouseup', function () {
    cursor.classList.remove('is-clicking');
  }, { passive: true });
  document.addEventListener('mouseleave', function () {
    cursor.classList.remove('is-visible');
  });
  document.addEventListener('mouseenter', function () {
    cursor.classList.add('is-visible');
  });

  pointerQuery.addEventListener?.('change', function (event) {
    if (!event.matches) {
      cursor.remove();
      document.body.classList.remove('has-codentra-cursor');
    }
  });
})();
