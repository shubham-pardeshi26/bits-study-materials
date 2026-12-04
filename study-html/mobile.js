// Shared phone helper for every study page (pairs with mobile.css; desktop is untouched).
(function () {
  var mq = window.matchMedia('(max-width: 900px)');
  if (!mq.matches) return;

  // 1. Sidebar -> "Contents" bar with Home link; tap to open, tap a link to close.
  var nav = document.querySelector('nav#side, aside#nav, #side');
  if (nav) {
    nav.classList.add('mnav');
    nav.classList.remove('shut');               // llm-genai pages start collapsed via .shut
    var home = nav.querySelector('a[href$="index.html"]');
    var bar = document.createElement('div');
    bar.className = 'mbar';
    var btn = document.createElement('button');
    btn.type = 'button';
    btn.textContent = '☰ Contents';
    btn.setAttribute('aria-expanded', 'false');
    bar.appendChild(btn);
    if (home) {
      var h = document.createElement('a');
      h.href = home.getAttribute('href');
      h.textContent = '⌂ Home';
      bar.appendChild(h);
    }
    nav.insertBefore(bar, nav.firstChild);
    btn.addEventListener('click', function () {
      var open = nav.classList.toggle('open');
      btn.setAttribute('aria-expanded', open ? 'true' : 'false');
      btn.textContent = open ? '✕ Close' : '☰ Contents';
    });
    nav.addEventListener('click', function (e) {
      var a = e.target.closest('a');
      if (a && a.parentNode !== bar && nav.classList.contains('open')) btn.click();
    });
  }

  // 2. Wide diagrams keep readable text: give them a minimum width and let them swipe.
  // ponytail: 0.8 x viewBox width (~10px text); tune here if diagrams feel too big/small.
  var avail = document.documentElement.clientWidth - 24;
  [].forEach.call(document.querySelectorAll('main svg[viewBox]'), function (svg) {
    var vb = svg.getAttribute('viewBox').split(/[\s,]+/);
    var w = parseFloat(vb[2]);
    if (!(w > 520) || svg.closest('.mscroll, nav, aside, button')) return;
    var min = Math.round(w * 0.8);
    if (min <= avail) return;
    var wrap = document.createElement('div');
    wrap.className = 'mscroll';
    svg.parentNode.insertBefore(wrap, svg);
    wrap.appendChild(svg);
    svg.style.minWidth = min + 'px';
  });
})();
