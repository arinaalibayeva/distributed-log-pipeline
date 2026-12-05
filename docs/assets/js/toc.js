// Builds the contents list in the left box from the page's main (h2) headings,
// and highlights the section you're currently reading.
(function () {
  var nav = document.querySelector("nav.toc");
  var headings = Array.prototype.slice.call(
    document.querySelectorAll("section h2[id]")
  );
  if (!nav || headings.length === 0) return;

  var title = document.createElement("p");
  title.className = "toc-title";
  title.textContent = "Contents";
  nav.appendChild(title);

  var links = headings.map(function (h) {
    var a = document.createElement("a");
    a.href = "#" + h.id;
    a.textContent = h.textContent;
    nav.appendChild(a);
    return a;
  });

  function highlight() {
    var current = 0;
    for (var i = 0; i < headings.length; i++) {
      if (headings[i].getBoundingClientRect().top <= 120) current = i;
    }
    // At the very bottom of the page, the last section counts as current.
    if (window.innerHeight + window.scrollY >= document.body.scrollHeight - 2) {
      current = headings.length - 1;
    }
    links.forEach(function (a, i) {
      a.classList.toggle("active", i === current);
    });
  }

  window.addEventListener("scroll", highlight, { passive: true });
  highlight();
})();
