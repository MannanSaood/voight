// Tabs, copy buttons and small movements. The pages can be read without it.
{
  const calm = matchMedia("(prefers-reduced-motion: reduce)").matches;

  for (const list of document.querySelectorAll("[role=tablist]")) {
    const tabs = [...list.children], panels = tabs.map((t) => document.getElementById(t.getAttribute("aria-controls")));
    const pick = (i, focus) => {
      tabs.forEach((t, n) => {
        t.setAttribute("aria-selected", n === i);
        t.tabIndex = n === i ? 0 : -1;
        panels[n].hidden = n !== i;
      });
      if (focus) tabs[i].focus();
    };
    tabs.forEach((t, i) => {
      t.addEventListener("click", () => pick(i));
      t.addEventListener("keydown", (e) => {
        const to = { ArrowRight: i + 1, ArrowLeft: i - 1, Home: 0, End: tabs.length - 1 }[e.key];
        if (to === undefined) return;
        e.preventDefault();
        pick((to + tabs.length) % tabs.length, true);
      });
    });
    if (list.getAttribute("aria-label") === "Your system" && /Windows/.test(navigator.userAgent)) pick(1);
  }

  for (const pre of document.querySelectorAll("pre")) {
    const box = document.createElement("div"), button = document.createElement("button");
    box.className = "copy";
    pre.replaceWith(box);
    button.type = "button";
    button.textContent = "Copy";
    button.addEventListener("click", async () => {
      try { await navigator.clipboard.writeText(pre.textContent.trim()); button.textContent = "Copied"; }
      catch { button.textContent = "Select it"; }
      setTimeout(() => { button.textContent = "Copy"; }, 1600);
    });
    box.append(pre, button);
  }

  // Parts below the first screen come in once, when they are reached.
  if (!calm) {
    const show = new IntersectionObserver((all) => {
      for (const e of all) if (e.isIntersecting) { e.target.classList.add("in"); show.unobserve(e.target); }
    }, { threshold: 0.15, rootMargin: "0px 0px -8% 0px" });
    for (const e of document.querySelectorAll(".head, .app, .reach, .bento article, .guides li, .start")) {
      if (e.getBoundingClientRect().top < innerHeight) continue;
      e.classList.add("later");
      show.observe(e);
    }
  }

  // 2,004 dots, read in one sweep.
  const field = document.querySelector(".field canvas");
  if (field) {
    const c = field.getContext("2d"), N = 2004;
    let seen = false, queued = false;
    const draw = (now) => {
      queued = false;
      const w = field.clientWidth, h = field.clientHeight, d = Math.min(devicePixelRatio || 1, 2);
      if (field.width !== Math.round(w * d)) { field.width = Math.round(w * d); field.height = Math.round(h * d); }
      c.setTransform(d, 0, 0, d, 0, 0);
      c.clearRect(0, 0, w, h);
      const gap = Math.sqrt(w * h / N), cols = Math.ceil(w / gap), rows = Math.ceil(N / cols), gx = w / cols, gy = h / rows;
      const head = calm ? 9 : ((now / 5000) % 1.35) * (cols + 10);
      for (let i = 0; i < N; i++) {
        const x = i % cols, y = (i / cols) | 0, past = head - x - Math.sin(y * 0.7) * 1.2;
        const glow = past > 0 ? Math.max(0, 1 - past / 14) : 0;
        c.globalAlpha = 0.2 + 0.8 * glow;
        c.fillStyle = glow > 0.02 ? "#35d0c1" : "#8fa0ab";
        const r = 0.9 + glow * 0.9;
        c.fillRect(x * gx + gx / 2 - r, y * gy + gy / 2 - r, r * 2, r * 2);
      }
      if (seen && !calm) next();
    };
    const next = () => { if (!queued) { queued = true; requestAnimationFrame(draw); } };
    new IntersectionObserver(([e]) => { seen = e.isIntersecting; if (seen) next(); }).observe(field);
  }
}
