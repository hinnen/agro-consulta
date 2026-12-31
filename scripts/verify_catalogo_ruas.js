/* Busca local das ruas do catálogo: José e rua fora do Centro. */
const fs = require("fs");
const path = require("path");

const dados = JSON.parse(
  fs.readFileSync(path.join(__dirname, "..", "produtos/data/jacupiranga_ruas.json"), "utf8")
);
const ruas = dados.ruas || [];

function chaveRua(s) {
  return String(s || "").normalize("NFD").replace(/[\u0300-\u036f]/g, "").toLowerCase().trim();
}
function notaRua(nome, q) {
  const k = chaveRua(nome);
  const miolo = k.replace(/^(rua|avenida|alameda|travessa|estrada municipal|estrada|rodovia|praca|ladeira|viela)\s+/, "");
  if (miolo.indexOf(q) === 0 || k.indexOf(q) === 0) return 0;
  if (miolo.split(" ").some((t) => t.indexOf(q) === 0)) return 1;
  if (k.indexOf(q) >= 0) return 2;
  return 9;
}
function buscar(q, bairro) {
  const filtrar = (base) =>
    base
      .map((r) => ({ r, n: notaRua(r.n, q) }))
      .filter((x) => x.n < 9)
      .sort((a, b) => a.n - b.n || chaveRua(a.r.n).localeCompare(chaveRua(b.r.n)))
      .slice(0, 6)
      .map((x) => x.r);
  if (bairro) {
    const locais = filtrar(ruas.filter((r) => r.b === bairro));
    if (locais.length) return locais;
  }
  return filtrar(ruas);
}

let ok = 0;
const fails = [];
function check(cond, msg) {
  if (cond) ok += 1;
  else fails.push(msg);
}

check(ruas.length >= 400, "lista com pelo menos 400 ruas");
const jose = buscar("jose", "");
check(jose.length >= 2, "José sugere mais de uma rua");
check(jose.some((r) => chaveRua(r.n).includes("jose bonifacio")), "José inclui José Bonifácio");
const joseB = buscar("jose b", "");
check(joseB.some((r) => chaveRua(r.n).includes("jose bonifacio")), "José B acha José Bonifácio");
const cajamar = buscar("cajamar", "");
check(cajamar.some((r) => chaveRua(r.n).includes("cajamar") && r.b && r.b !== "Centro"), "Cajamar fora do Centro");
const vila = buscar("cajamar", "Novo Botujuru");
check(vila.some((r) => r.b === "Novo Botujuru"), "filtro do bairro Novo Botujuru");

if (fails.length) {
  console.log("FAIL", fails.join(" | "));
  process.exit(1);
}
console.log("checks_ok=" + ok + " ruas=" + ruas.length);
console.log("VERIFY_CATALOGO_RUAS_OK");
