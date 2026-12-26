// The eye on the home page. It has 2,004 strands, one for each topic in the
// largest test cluster. Eight of them are faults. The iris turns until a fault
// is under the reading mark, the fault lights up, and its card appears.
{
  const eye = document.querySelector(".eye"), canvas = eye.querySelector("canvas");
  const cards = [...eye.querySelectorAll(".finding")], toggle = eye.querySelector(".toggle");
  const still = matchMedia("(prefers-reduced-motion: reduce)");
  const gl = canvas.getContext("webgl", { antialias: true, alpha: true, premultipliedAlpha: true });

  const STRANDS = 2004, PARTS = 30, FAULTS = 8, TURN = Math.PI * 2;
  const MARK = 120 * Math.PI / 180; // where the reading mark is, clockwise from the right
  const show = (i) => cards.forEach((c, n) => c.classList.toggle("on", n === i));

  const VERTEX = `
    attribute vec4 a;  // angle, place along the strand, two random numbers
    attribute vec2 b;  // 0 strand, 1 fault, 2 tick; sideways offset
    uniform float time, turn, pupil, open, flare, pick, mark, gain;
    uniform vec2 gaze;
    varying vec4 color;
    void main() {
      float t = a.y, r, th;
      vec3 c; float alpha;
      if (b.x > 1.5) {
        float d = abs(atan(sin(a.x - mark), cos(a.x - mark)));
        float near = 1.0 - smoothstep(0.0, 0.5, d);
        r = mix(1.075, 1.075 + 0.016 + 0.02 * a.z, t);
        color = vec4(mix(vec3(0.42, 0.5, 0.55), vec3(1.0, 0.62, 0.42), near * flare) * (0.28 + 0.5 * near) * open, 0.0);
        gl_Position = vec4(cos(a.x) * r * 0.8, -sin(a.x) * r * 0.8, 0.0, 1.0);
        return;
      }
      float grow = clamp(open * 1.7 - a.z * 0.7, 0.0, 1.0);
      grow = 1.0 - pow(1.0 - grow, 3.0);
      float s = t * grow;
      float ang = a.x;
      // Fibres run in loose bundles, and weave most near the pupil.
      float bundle = sin(ang * 41.0) * 0.5 + sin(ang * 17.0 + 1.7) * 0.5;
      float weave = 0.030 * sin(s * 8.0 + a.z * 6.283 + time * 0.30)
                  + 0.012 * sin(s * 21.0 + a.w * 6.283 - time * 0.22);
      weave *= smoothstep(0.0, 0.10, s) * (1.0 - 0.72 * s);
      float ripple = 0.018 * sin(s * 3.1416) * bundle;
      float depth = 0.5 + 0.5 * sin(ang * 23.0 + 0.6 * sin(ang * 5.0)) * sin(ang * 9.0 + 2.1);
      if (b.x > 0.5) {
        float on = 1.0 - step(0.5, abs(a.w - pick));
        float lit = on * flare;
        th = ang + (weave * 0.35) * (1.0 - lit * 0.8) + b.y * mix(0.0016, 0.0034, lit) + turn;
        r = mix(pupil * 0.99, mix(0.97, 1.16, lit), s);
        float soft = 1.0 - b.y * b.y / 30.0;
        c = mix(vec3(0.55, 0.75, 0.72) * 0.35, vec3(1.0, 0.36, 0.17), lit);
        alpha = soft * mix(0.25, 0.95, lit);
      } else {
        th = ang + weave + ripple + turn;
        r = mix(pupil + 0.02 * a.w, mix(0.90, 1.0, a.w), pow(s, 0.92));
        float zone = s + (a.z - 0.5) * 0.20 + bundle * 0.05;
        vec3 gold = vec3(1.0, 0.66, 0.24), teal = vec3(0.12, 0.74, 0.68), deep = vec3(0.03, 0.27, 0.36);
        c = mix(gold, teal, smoothstep(0.10, 0.44, zone));
        c = mix(c, deep, smoothstep(0.62, 1.02, zone));
        alpha = smoothstep(0.0, 0.05, s) * (1.0 - smoothstep(0.93, 1.0, s) * 0.8);
        alpha *= mix(0.16, 0.62, depth) + step(0.955, a.w) * 0.55;
        // The light comes from the upper left.
        alpha *= 0.72 + 0.38 * cos(th + 2.3);
        // The rest steps back while a fault is read.
        alpha *= (1.0 - 0.34 * flare) * gain;
      }
      vec2 p = vec2(cos(th), sin(th)) * r + gaze * (1.0 - 0.8 * min(r, 1.0));
      color = vec4(c * alpha, 0.0);
      gl_Position = vec4(p.x * 0.8, -p.y * 0.8, 0.0, 1.0);
    }`;
  const FRAGMENT = `precision mediump float; varying vec4 color; void main() { gl_FragColor = vec4(color.rgb, max(color.r, max(color.g, color.b))); }`;

  if (!gl) {
    eye.classList.add("plain");
    show(0);
  } else {
    const program = gl.createProgram();
    for (const [type, source] of [[gl.VERTEX_SHADER, VERTEX], [gl.FRAGMENT_SHADER, FRAGMENT]]) {
      const shader = gl.createShader(type);
      gl.shaderSource(shader, source);
      gl.compileShader(shader);
      if (!gl.getShaderParameter(shader, gl.COMPILE_STATUS)) console.error(gl.getShaderInfoLog(shader));
      gl.attachShader(program, shader);
    }
    gl.linkProgram(program);
    gl.useProgram(program);
    const at = Object.fromEntries(["time", "turn", "pupil", "open", "flare", "pick", "mark", "gain", "gaze"].map((n) => [n, gl.getUniformLocation(program, n)]));

    // A fixed random sequence, so that the eye is the same on every visit.
    let seed = 7;
    const random = () => ((seed = (seed * 16807) % 2147483647) - 1) / 2147483646;
    const data = [];
    const line = (angle, r1, r2, kind, offset, parts) => {
      for (let i = 0; i < parts; i++) for (const t of [i / parts, (i + 1) / parts]) data.push(angle, t, r1, r2, kind, offset);
    };
    const fault = (i) => i * TURN / FAULTS + 0.11;
    for (let i = 0; i < STRANDS - FAULTS; i++) line((i + random() * 1.6) / (STRANDS - FAULTS) * TURN, random(), random(), 0, 0, PARTS);
    for (let i = 0; i < FAULTS; i++) for (let k = -5; k <= 5; k++) line(fault(i), 0.2, i, 1, k, PARTS);
    for (let i = 0; i < 180; i++) line(i / 180 * TURN, i % 15 ? 0 : 1, 0, 2, 0, 1);
    gl.bindBuffer(gl.ARRAY_BUFFER, gl.createBuffer());
    gl.bufferData(gl.ARRAY_BUFFER, new Float32Array(data), gl.STATIC_DRAW);
    [["a", 4, 0], ["b", 2, 16]].forEach(([name, n, offset]) => {
      const where = gl.getAttribLocation(program, name);
      gl.enableVertexAttribArray(where);
      gl.vertexAttribPointer(where, n, gl.FLOAT, false, 24, offset);
    });
    gl.enable(gl.BLEND);
    gl.blendFunc(gl.ONE, gl.ONE);
    gl.uniform1f(at.mark, MARK);

    const ease = (x) => (x < 0.5 ? 4 * x * x * x : 1 - Math.pow(-2 * x + 2, 3) / 2);
    const target = (n) => MARK - fault(0) - n * TURN / FAULTS;
    let n = 0, time = 0, phase = 0, open = 0, flare = 0, turn = target(0) + 0.9, from = turn;
    let gx = 0, gy = 0, wantX = 0, wantY = 0, playing = !still.matches, seen = true, last = 0, queued = false;
    const SPIN = 1.9, READ = 5.2;

    const draw = () => {
      const size = Math.round(canvas.clientWidth * Math.min(devicePixelRatio || 1, 2));
      if (canvas.width !== size) canvas.width = canvas.height = size;
      gl.viewport(0, 0, size, size);
      gl.clearColor(0, 0, 0, 0);
      gl.clear(gl.COLOR_BUFFER_BIT);
      const breath = 0.008 * Math.sin(time * 0.9);
      gl.uniform1f(at.time, time);
      gl.uniform1f(at.turn, turn);
      gl.uniform1f(at.open, open);
      gl.uniform1f(at.flare, flare);
      gl.uniform1f(at.pick, ((n % FAULTS) + FAULTS) % FAULTS);
      gl.uniform1f(at.pupil, 0.375 - 0.055 * flare + breath);
      // The strands are one pixel wide, so a small eye is denser and needs less light.
      gl.uniform1f(at.gain, Math.min(1, 0.45 + size / 2200));
      gl.uniform2f(at.gaze, gx, gy);
      gl.drawArrays(gl.LINES, 0, data.length / 6);
      eye.style.setProperty("--gx", gx.toFixed(4));
      eye.style.setProperty("--gy", gy.toFixed(4));
    };
    const step = (dt) => {
      time += dt; phase += dt;
      open = Math.min(1, open + dt / 1.6);
      if (phase < SPIN) {
        turn = from + (target(n) - from) * ease(phase / SPIN);
        flare = Math.max(0, flare - dt * 4);
      } else {
        turn = target(n);
        const left = SPIN + READ - phase;
        flare = Math.min(1, Math.max(0, Math.min(flare + dt * 3.2, left * 3)));
        show(phase > SPIN + 0.25 && left > 0.35 ? n % cards.length : -1);
        if (left <= 0) { from = turn; n++; phase = 0; }
      }
      gx += (wantX + 0.012 * Math.sin(time * 0.7) - gx) * Math.min(1, dt * 4);
      gy += (wantY + 0.010 * Math.cos(time * 0.5) - gy) * Math.min(1, dt * 4);
    };
    const frame = (now) => {
      queued = false;
      if (!playing || !seen) return;
      step(Math.min(0.05, (now - last) / 1000));
      last = now;
      draw();
      next();
    };
    const next = () => { if (!queued) { queued = true; requestAnimationFrame(frame); } };
    const start = () => { last = performance.now(); next(); };

    addEventListener("pointermove", (e) => {
      if (e.pointerType !== "mouse") return;
      const box = canvas.getBoundingClientRect();
      const x = (e.clientX - box.left - box.width / 2) / innerWidth, y = (e.clientY - box.top - box.height / 2) / innerHeight;
      wantX = Math.max(-1, Math.min(1, x * 1.6)) * 0.085;
      wantY = Math.max(-1, Math.min(1, y * 1.6)) * 0.085;
    }, { passive: true });
    toggle.hidden = false;
    toggle.addEventListener("click", () => {
      playing = !playing;
      toggle.setAttribute("aria-pressed", !playing);
      if (playing) start();
    });
    new IntersectionObserver(([e]) => { const was = seen; seen = e.isIntersecting; if (seen && !was) start(); }).observe(eye);
    new ResizeObserver(() => { if (!playing) draw(); }).observe(canvas);

    if (playing) start();
    else {
      // Without motion: one still picture, with the first fault read.
      toggle.setAttribute("aria-pressed", true);
      open = 1; flare = 1; phase = SPIN + 1; turn = target(0);
      show(0);
      draw();
    }
  }
}
