"""Builds the website from site/home.html and the documents in docs/.

    python site/build.py OUT      writes OUT/voight/, which is what is published

It needs markdown-it-py, and either Go or the path of a built voight in $VOIGHT,
because the examples on the home page are what `voight demo` really prints.
The build fails if a link, title or address is wrong.
"""
import html, json, os, re, shutil, subprocess, sys
from pathlib import Path
from posixpath import normpath
from markdown_it import MarkdownIt

ROOT = Path(__file__).resolve().parent.parent
SITE = "https://mannansaood.github.io"
BASE = "/voight/"
REPO = "https://github.com/MannanSaood/voight"

# source, address, name in the menu, description for search engines
PAGES = [
    ("docs/problems/kafkatopic-ready-but-config-different.md", "problems/kafkatopic-ready-but-config-different/", "KafkaTopic is Ready, config is not",
     "A Strimzi KafkaTopic says Ready, but Kafka uses another value for retention or another setting. How to check both sides by hand, the causes, and the fix for each."),
    ("docs/problems/clients-fail-after-strimzi-ca-renewal.md", "problems/clients-fail-after-strimzi-ca-renewal/", "Clients fail after a CA renewal",
     "Kafka clients that read the old CA certificate at the start fail TLS after Strimzi renews the cluster CA. How to find which clients are at risk, and how to fix them."),
    ("docs/problems/kafka-acl-not-in-kafkauser.md", "problems/kafka-acl-not-in-kafkauser/", "An ACL that nobody declared",
     "Kafka has an ACL that no Strimzi KafkaUser declares. Why the User Operator has not removed it, how to check by hand, and how to fix it."),
    ("README.md", "docs/install/", "Install and use",
     "Install Voight on Linux, macOS or Windows, try it on a recorded problem without a cluster, then ask your own Strimzi Kafka cluster what is wrong."),
    ("README.md", "docs/questions/", "Questions",
     "Who Voight is for, what it finds, how it differs from kubectl, Argo CD and the Kafka scripts, what it cannot check, and how far you can trust it."),
    ("docs/setup.md", "docs/setup/", "Set up read-only access",
     "Give Voight a read-only identity in Kubernetes and Kafka with one script that you read first and run with your own kubectl."),
    ("docs/ci.md", "docs/ci/", "In a pipeline",
     "Run voight check --ci in a pipeline or on a schedule to fail when a Strimzi Kafka cluster differs from what was declared. Exit codes, options and JSON output."),
    ("docs/how-it-works.md", "docs/how-it-works/", "How it works",
     "How Voight compares Strimzi resources with the Kafka brokers, what each class of difference means, and what it never does."),
    ("docs/plan.md", "docs/plan/", "Rehearse an upgrade",
     "Rehearse a Strimzi or Kafka upgrade on a throwaway cluster, and see which steps have no way back."),
    ("docs/restore.md", "docs/restore/", "Test a restore",
     "Run your own Kafka backup and restore scripts on throwaway clusters, and see what did not come back."),
    ("docs/replay.md", "docs/replay/", "Repeat a failure",
     "Turn a Kafka failure on Strimzi into a file that repeats it on a throwaway cluster."),
]
GROUPS = [("Solve a problem", PAGES[:3]), ("Use it", PAGES[3:8]), ("Rehearse", PAGES[8:])]
GROUPS = [GROUPS[1], GROUPS[0], GROUPS[2]]
# The parts of the README that are a page of their own, so that nothing is written twice.
PARTS = {"docs/install/": ("Install and use Voight", ["Try it now, without a cluster", "Use it on your cluster"]),
         "docs/questions/": ("Questions about Voight", ["Questions"])}
ADDRESS = {src: BASE + to for src, to, _, _ in PAGES if src != "README.md"}
ADDRESS |= {"docs/README.md": BASE + "docs/how-it-works/", "README.md": BASE}
ANCHOR = {"try-it-now-without-a-cluster": BASE + "docs/install/"}


ICONS = {
    "arrow": '<path d="M4 12h15M13 6l6 6-6 6"/>',
    "check": '<path d="M5 12.5l4.5 4.5L19 7"/>',
    "cross": '<path d="M6.5 6.5l11 11m0-11l-11 11"/>',
    "pause": '<path d="M9 6v12M15 6v12"/>',
    "play": '<path d="M8 5.5v13l10-6.5z"/>',
    "github": '<path d="M9 19c-5 1.5-5-2.5-7-3m14 6v-3.87a3.37 3.37 0 0 0-.94-2.61c3.14-.35 6.44-1.54 6.44-7A5.44 5.44 0 0 0 20 4.77 5.07 5.07 0 0 0 19.91 1S18.73.65 16 2.48a13.38 13.38 0 0 0-7 0C6.27.65 5.09 1 5.09 1A5.07 5.07 0 0 0 5 4.77a5.44 5.44 0 0 0-1.5 3.78c0 5.42 3.3 6.61 6.44 7A3.37 3.37 0 0 0 9 18.13V22"/>',
}


def icon(name):
    return f'<svg class="i" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" aria-hidden="true">{ICONS[name]}</svg>'


def slug(text):
    return re.sub(r"\s", "-", re.sub(r"[^\w\s-]", "", text.lower()).strip())


def text_of(markup):
    markup = re.sub(r"<(script|style)\b.*?</\1>", " ", markup, flags=re.S)
    return " ".join(html.unescape(re.sub(r"<[^>]+>", " ", markup)).split())


def link(src, href):
    """Where a link in the document src leads on the website."""
    if re.match(r"[a-z]+:|#", href):
        return href
    path, _, anchor = href.partition("#")
    path = normpath(os.path.join(os.path.dirname(src), path).replace("\\", "/"))
    if not (ROOT / path).exists():
        raise SystemExit(f"{src}: no such file: {href}")
    if anchor in ANCHOR:
        return ANCHOR[anchor]
    if path in ADDRESS:
        return ADDRESS[path] + ("#" + anchor if anchor else "")
    kind = "tree" if (ROOT / path).is_dir() else "blob"
    return f"{REPO}/{kind}/main/{path}" + ("#" + anchor if anchor else "")


def part(text, title, sections):
    """A page made of some of the sections of the README."""
    out = "# " + title + "\n"
    for name in sections:
        body = re.search(rf"^## {re.escape(name)}\n(.*?)(?=^## |\Z)", text, re.S | re.M)
        if not body:
            raise SystemExit(f"README.md has no section {name!r}")
        out += (f"\n## {name}\n" if len(sections) > 1 else "") + (body[1] if len(sections) > 1 else body[1].replace("\n### ", "\n## "))
    return out


def document(src, to):
    md = MarkdownIt("commonmark", {"html": False}).enable("table")
    text = (ROOT / src).read_text("utf-8")
    tokens = md.parse(part(text, *PARTS[to]) if to in PARTS else text)
    title = None
    for i, t in enumerate(tokens):
        if t.type == "heading_open":
            words = "".join(c.content for c in tokens[i + 1].children)
            t.attrSet("id", slug(words))
            if t.tag == "h1":
                title = title or words
        for c in t.children or []:
            if c.type == "link_open":
                c.attrSet("href", link(src, c.attrGet("href")))
    body = md.renderer.render(tokens, md.options, {})
    body = re.sub(r'<pre><code class="language-mermaid">.*?</code></pre>\n?', "", body, flags=re.S)
    body = body.replace("<table>", '<div class="scroll"><table>').replace("</table>", "</table></div>")
    return title, body


def page(to, title, description, body, data, kind="website", index=True):
    url = SITE + BASE + to
    e = html.escape
    foot = "".join(f"<div><h2>{g}</h2>" + "".join(f'<a href="{BASE}{p[1]}">{p[2]}</a>' for p in ps) + "</div>" for g, ps in GROUPS)
    return f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>{e(title)}</title>
<meta name="description" content="{e(description)}">
{f'<link rel="canonical" href="{url}">' if index else '<meta name="robots" content="noindex">'}
<meta property="og:type" content="{kind}">
<meta property="og:site_name" content="Voight">
<meta property="og:title" content="{e(title)}">
<meta property="og:description" content="{e(description)}">
<meta property="og:url" content="{url}">
<meta property="og:image" content="{SITE}{BASE}social.png">
<meta property="og:image:alt" content="Voight, a read-only drift checker for Strimzi on Kubernetes">
<meta name="twitter:card" content="summary_large_image">
<meta name="color-scheme" content="dark">
<link rel="icon" href="{BASE}mark.svg" type="image/svg+xml">
<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link rel="stylesheet" href="https://fonts.googleapis.com/css2?family=Geist:wght@400;500&family=Geist+Mono:wght@400;500&display=swap">
<link rel="stylesheet" href="{BASE}style.css">
{f'<script type="application/ld+json">{json.dumps(data)}</script>' if data else ''}
</head>
<body{' class="doc-page"' if kind == "article" else ""}>
<a class="skip" href="#main">Skip to the content</a>
<header class="bar-top"><div class="wrap"><a class="logo" href="{BASE}" aria-label="Voight, home">{LOGO}</a><nav aria-label="Main"><a href="{BASE}#product">Product</a><a href="{BASE}#guides">Guides</a><a class="keep" href="{BASE}docs/install/">Docs</a><a class="keep" href="{REPO}">GitHub</a><a class="btn main" href="{BASE}#install">Install</a></nav></div></header>
<main id="main">
{body}
</main>
<footer><div class="wrap"><div class="foot"><a class="logo" href="{BASE}" aria-label="Voight, home">{LOGO}</a>{foot}<div><h2>Project</h2><a href="{REPO}">Source code</a><a href="{REPO}/releases/latest">Downloads</a><a href="{REPO}/issues">Report a problem</a></div></div>
<p class="legal"><a href="{REPO}/blob/main/LICENSE">Apache 2.0</a>. The name comes from the Voight-Kampff test in Blade Runner. Voight is not connected to the film, Strimzi or Apache Kafka.</p></div></footer>
<script src="{BASE}site.js" defer></script>
</body>
</html>
"""


def demo(name):
    exe = os.environ.get("VOIGHT")
    out = subprocess.run(([exe] if exe else ["go", "run", "."]) + ["demo", name],
                         cwd=ROOT, check=True, capture_output=True, text=True, encoding="utf-8").stdout
    finding, rows = out.split("\n\n", 1)[1].split("\nNot checked:")[0].strip().split("\n\n", 1)
    answer = f'<p class="finds">{html.escape(finding, quote=False)}</p><dl>'
    names = []
    for label, value in re.findall(r"^  (\S.{9}) (.*(?:\n {4,}.*)*)", rows, re.M):
        names.append(label.strip())
        lines = ""
        for line in value.split("\n"):
            words = html.escape(line.strip(), quote=False)
            lines += f"<code>{words}</code>" if words.startswith("kubectl ") else f"<span>{words}</span>"
        answer += f"<dt>{label.strip()}</dt><dd>{lines}</dd>"
    if names != ["Why", "Leads to", "Do", "Evidence"]:
        raise SystemExit(f"cannot read what voight demo {name} prints: {names}")
    return answer.replace("PROVEN.", "<mark>PROVEN.</mark>", 1) + "</dl>"


def check(out, pages):
    seen, bad = {}, []
    files = {p.relative_to(out).as_posix(): p for p in out.rglob("*") if p.is_file()}
    for to, markup in pages.items():
        for what, found in (("title", re.findall(r"<title>(.*?)</title>", markup)), ("description", re.findall(r'name="description" content="(.*?)"', markup))):
            if len(found) != 1 or found[0] in seen:
                bad.append(f"{to}: {what} is missing or used twice")
            seen[found[0]] = to
        if f'rel="canonical" href="{SITE}{BASE}{to}"' not in markup:
            bad.append(f"{to}: wrong canonical")
        if markup.count("<h1") != 1:
            bad.append(f"{to}: needs one h1")
        if len(text_of(markup.split("<main", 1)[1].split("</main>")[0]).split()) < 120:
            bad.append(f"{to}: too little text")
        ids = re.findall(r'\bid="([^"]+)"', markup)
        if len(ids) != len(set(ids)):
            bad.append(f"{to}: an id is used twice")
        for href in re.findall(r'(?:href|src)="([^"]+)"', markup):
            path, _, anchor = href.partition("#")
            if href.startswith(REPO + "/blob/main/") or href.startswith(REPO + "/tree/main/"):
                if not (ROOT / path.split("/main/", 1)[1]).exists():
                    bad.append(f"{to}: not in the repository: {href}")
            if re.match(r"https?:", href):
                continue
            if path and not path.startswith(BASE):
                bad.append(f"{to}: leaves the site: {href}")
                continue
            target = path[len(BASE):] if path else to
            name = target + "index.html" if target == "" or target.endswith("/") else target
            if name not in files:
                bad.append(f"{to}: broken link: {href}")
            elif anchor and f'id="{anchor}"' not in files[name].read_text("utf-8"):
                bad.append(f"{to}: no such place: {href}")
    if bad:
        raise SystemExit("\n".join(bad))


def main():
    global LOGO
    out = Path(sys.argv[1]).resolve() / BASE.strip("/")
    if out.exists() and not (out / "sitemap.xml").exists():
        raise SystemExit(f"{out} is not an earlier build")
    shutil.rmtree(out, ignore_errors=True)
    out.mkdir(parents=True)
    LOGO = re.sub("#1B2430", "currentColor", (ROOT / "docs/images/logo-light.svg").read_text("utf-8")).strip()
    for name, src in (("style.css", "site/style.css"), ("site.js", "site/site.js"), ("iris.js", "site/iris.js"), ("mark.svg", "docs/images/mark.svg"), ("social.png", "docs/images/social.png")):
        shutil.copy(ROOT / src, out / name)

    home = (ROOT / "site/home.html").read_text("utf-8")
    home = re.sub(r"\{\{demo (\S+)\}\}", lambda m: demo(m[1]), home)
    home = re.sub(r"\{\{icon (\S+)\}\}", lambda m: icon(m[1]), home).replace("{{base}}", BASE).replace("{{repo}}", REPO)
    about = "Voight is a read-only command line tool for Apache Kafka on Kubernetes with Strimzi. It finds config drift, undeclared ACLs and clients on an old CA, and explains the cause."
    app = {"@context": "https://schema.org", "@type": "SoftwareApplication", "name": "Voight", "description": about, "url": SITE + BASE,
           "applicationCategory": "DeveloperApplication", "operatingSystem": "Linux, macOS, Windows", "license": "https://www.apache.org/licenses/LICENSE-2.0",
           "downloadUrl": REPO + "/releases/latest", "sameAs": REPO, "offers": {"@type": "Offer", "price": "0", "priceCurrency": "USD"}}
    pages = {"": page("", "Voight: find Kafka config drift on Strimzi, and why", about, home, app)}
    for src, to, _, description in PAGES:
        title, body = document(src, to)
        side = "".join(f"<h2>{g}</h2>" + "".join(f'<a href="{BASE}{p[1]}"' + (' aria-current="page"' if p[1] == to else "") + f">{p[2]}</a>" for p in ps) for g, ps in GROUPS)
        parts = re.findall(r'<h2 id="([^"]+)">(.*?)</h2>', body)
        here = "<h2>On this page</h2>" + "".join(f'<a href="#{i}">{re.sub("<[^>]+>", "", t)}</a>' for i, t in parts) if len(parts) > 1 else ""
        order = [p for _, ps in GROUPS for p in ps]
        n = [p[1] for p in order].index(to)
        more = (f'<a href="{BASE}{order[n - 1][1]}"><small>Previous</small>{order[n - 1][2]}</a>' if n else "") + (f'<a href="{BASE}{order[n + 1][1]}"><small>Next</small>{order[n + 1][2]}</a>' if n + 1 < len(order) else "")
        data = {"@context": "https://schema.org", "@type": "TechArticle", "headline": title, "description": description, "url": SITE + BASE + to}
        pages[to] = page(to, title if "Voight" in title else f"{title} · Voight", description,
                         f'<div class="doc wrap"><nav class="menu" aria-label="Documents">{side}</nav><article class="text">{body}<nav class="next" aria-label="More documents">{more}</nav><p class="edit"><a href="{REPO}/blob/main/{src}">Improve this page on GitHub</a></p></article><nav class="here" aria-label="On this page">{here}</nav></div>', data, "article")
    for to, markup in pages.items():
        (out / to).mkdir(parents=True, exist_ok=True)
        (out / to / "index.html").write_text(markup, "utf-8", newline="\n")
    (out / "404.html").write_text(page("404.html", "Page not found · Voight", "This page does not exist.",
        f'<section class="wrap lost"><h1>There is no such page</h1><p>You asked for something that is not here. Start from <a href="{BASE}">the home page</a>.</p></section>', None, index=False), "utf-8", newline="\n")
    urls = "".join(f"<url><loc>{SITE}{BASE}{to}</loc></url>\n" for to in pages)
    (out / "sitemap.xml").write_text(f'<?xml version="1.0" encoding="UTF-8"?>\n<urlset xmlns="http://www.sitemaps.org/schemas/sitemap/0.9">\n{urls}</urlset>\n', "utf-8")
    check(out, pages)
    print(f"{len(pages)} pages in {out}")


main()
