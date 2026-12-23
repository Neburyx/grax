import { describe, expect, it } from 'vitest';
import { contentProblems } from '../content.ts';

const script = '<script type="module" crossorigin src="/assets/a.js"></script>';
const page = (body: string) =>
  `<!doctype html>\n<html lang="en"><head>${script}</head>${body}</html>`;

describe('markup', () => {
  it.each([
    ['inline script', '<script>go()</script>'],
    ['a script with a source and a body', '<script src="/a.js">go()</script>'],
    ['a script behind an empty comment', '<!--><script>go()</script>-->'],
    ['inline handler', '<p onclick="go()">x</p>'],
    ['inline handler after a slash', '<svg/onload=go()>'],
    ['inline style', '<p style="color:red">x</p>'],
    ['a style element', '<style>p{}</style>'],
    ['a frame', '<iframe src="/a.html"></iframe>'],
    ['a refresh', '<meta http-equiv="refresh" content="0">'],
    ['external image', '<img src="https://e.test/a.png">'],
    ['protocol-relative link', '<link rel="preconnect" href="//e.test">'],
    ['data URL', '<img src="data:image/png;base64,AA==">'],
    ['blob URL', '<img src="blob:http://e.test/1">'],
    ['javascript URL', '<a href=" JavaScript:go()">x</a>'],
    ['split scheme', '<img src="ht\ntps://e.test/a">'],
    ['encoded scheme', '<img src="&#104;ttps://e.test/a">'],
    ['second source of a set', '<img srcset="/a.png 1x, https://e.test/b.png 2x">'],
    ['backslashes for slashes', '<img src="/\\e/a.png">'],
    ['a control character first', '<img src="\u0001https://e.test/a">'],
    ['a data URL in a source set', '<img srcset="data:,x 1x">'],
    ['a blob URL after another source', '<img srcset="/a.png 1x,blob:x 2x">'],
    ['an encoded style URL', '<rect fill="&#117;rl(//e.test/a)"/>'],
    ['url in an attribute', '<rect fill="url(https://e.test/a.svg#x)"/>'],
    ['unreadable markup', '<img src="/a.png'],
  ])('refuses %s', async (_, body) => {
    expect(await contentProblems('index.html', page(body))).not.toEqual([]);
  });

  it('accepts the built page, namespaces, comments and local references', async () => {
    const body = `<!-- https://e.test --><body><a href="/schema#a">About https://e.test</a>
      <svg xmlns="http://www.w3.org/2000/svg" xmlns:xlink="http://www.w3.org/1999/xlink">
      <use href="#i" fill="url(#g)"/></svg><p title="a &quot;b&quot;" aria-label="&lt;" class="a&gt;b" data-x="&quot;">x</p></body>`;
    expect(await contentProblems('index.html', page(body))).toEqual([]);
  });

  it('refuses a stylesheet instruction in an image', async () => {
    const svg = '<?xml-stylesheet href="/a.css"?><svg/>';
    expect(await contentProblems('a.svg', svg)).not.toEqual([]);
  });
});

describe('style sheets', () => {
  it.each([
    'a{background:url(https://e.test/a.png)}',
    'a{background:url( "//e.test/a.png" )}',
    '@import"https://e.test/a.css";',
    'a{background:image-set("https://e.test/a.png" 1x)}',
    'a{background:u\\72l(https://e.test/a)}',
    'a{background:url(\\68ttps://e.test/a)}',
    '@font-face{src:url(data:font/woff2;base64,AA)}',
    'a{content:"/*";background:url(//e.test/a)}',
    'a{background:url(//intranet/a)}',
    'a::after{content:"\\"";background:url("https://e.test/a.png")}',
    '@namespace x url(https://e.test/ns);',
  ])('refuses %s', async (css) => {
    expect(await contentProblems('a.css', css)).toHaveLength(1);
  });

  it('accepts local references, licence comments and text', async () => {
    const css = `/*! MIT https://e.test */ @import"/a.css"; .a\\:b{content:"\\""}
      @namespace svg url(http://www.w3.org/2000/svg); @namespace "http://www.w3.org/1999/xhtml";
      a::after{content:"see https://e.test";background:url(./a.png)}`;
    expect(await contentProblems('a.css', css)).toEqual([]);
  });
});

describe('scripts', () => {
  it.each([
    'eval(x)',
    '(0, eval)(x)',
    'globalThis["eval"](x)',
    'new Function("a", "return a")',
    'window.Function("return this")()',
    'setTimeout("go()", 1)',
    'node.setAttribute("onclick", text)',
    'fetch("https://e.test/a")',
    'fetch("\\\\\\\\e.test/a")',
    'const u = "//e.test/a"; fetch(u)',
    'import("https://e.test/a.js")',
    'new Worker(new URL("https://e.test/w.js"))',
    ['img.src = `https://e.test/', '{id}`'].join('$'),
    'img.src = "data:image/png;base64,AA=="',
    'img.src = "data:,x"',
    'fetch("//intranet/api")',
    'fetch("http://www.w3.org/2000/svg")',
    'import("http://www.w3.org/2000/svg")',
    'new Worker("//w")',
    'new SharedWorker("//w")',
    'new WebSocket("//w")',
    'new EventSource("//w")',
    'xhr.open("GET", "//intranet/a")',
    'importScripts("/a.js", "//w")',
    'new URL("//intranet", base)',
    'img.src = "//" + host',
    'a.href = "javascript:go()"',
    'el.setAttribute("src", "//w")',
    'img.srcset = "/a.png 1x, https://e.test/b.png 2x"',
    'link.imageSrcset = "/a.png 1x, //w/b.png 2x"',
    'el.setAttribute("srcset", "data:,x 1x")',
    'el.setAttribute("imagesrcset", "/a.png 1x,blob:x 2x")',
    'const u = "blob:http://e.test/1"',
    'navigator.sendBeacon("/a", x)',
    'const { sendBeacon: s } = navigator',
    'window.dataLayer.push({})',
    'gtag("event", "x")',
    'const u = "http://www.w3.org/2000/svg/x"',
    'const u = "https://react.dev/errors/?x"',
    'Function.call(null, "return 1")()',
    'Function.apply(null, ["return 1"])',
    'Reflect.construct(Function, ["return 1"])',
    'const F = Function; F("return 1")',
    'window["Function"]("return 1")',
    'Function.prototype.constructor("return 1")',
    'x instanceof Function.call(null, "return 1")',
    'location.assign("javascript:alert(1)")',
    'const u = " JavaScript:go()"',
  ])('refuses %s', async (source) => {
    expect(await contentProblems('a.js', source)).not.toEqual([]);
  });

  it('accepts the ordinary code of libraries', async () => {
    const source = `/*! @license MIT https://e.test/licence */
      document.createElementNS("http://www.w3.org/2000/svg", "svg");
      const react = "https://react.dev/errors/" + code;
      throw new Error("see https://codemirror.net/docs/ref/#state");
      const base = "http://" + host; if (u.startsWith("data:") || u.startsWith("blob:")) go();
      const label = "data: none"; setTimeout(go, 1); fn instanceof Function;
      Function.prototype.toString.call(fn); el.setAttribute("open", ""); el.onclick = go;
      new URL("/query", location.href); img.srcset = "/a.png 1x, /b.png 2x"; x = "// comment"; re = "\\\\w+"; path = "//a//b";
      if (location.protocol === "file:") go(); x = "// more"; y = "say javascript: no";`;
    expect(await contentProblems('a.js', source)).toEqual([]);
  });

  it('refuses a script it cannot parse', async () => {
    await expect(contentProblems('a.js', 'const =')).rejects.toThrow();
  });
});

describe('other files', () => {
  it('passes an image or font that starts as one', async () => {
    const png = Buffer.from('89504e470d0a1a0a00', 'hex');
    expect(await contentProblems('a.png', png)).toEqual([]);
    expect(await contentProblems('a.woff2', 'wOF2..')).toEqual([]);
    expect(await contentProblems('a.png', 'wOF2..')).toHaveLength(1);
    expect(await contentProblems('a.woff2', '')).toHaveLength(1);
  });

  it('reads every string of a data file', async () => {
    const data = '{"a":[{"icon":"https://e.test/i.png"}]}';
    expect(await contentProblems('a.json', data)).toHaveLength(1);
    expect(await contentProblems('a.json', '{"a":"javascript:go()"}')).toHaveLength(1);
    expect(await contentProblems('a.json', '{"a":["/i.png",1,null]}')).toEqual([]);
  });

  it('passes the notices and refuses a kind it cannot read', async () => {
    expect(await contentProblems('THIRD-PARTY-NOTICES.txt', 'https://e.test')).toEqual([]);
    for (const path of ['a.txt', 'a.js.map', 'a.mjs', 'a']) {
      expect(await contentProblems(path, '')).toHaveLength(1);
    }
  });
});
