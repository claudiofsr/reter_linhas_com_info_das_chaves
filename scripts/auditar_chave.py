#!/usr/bin/env python3
"""auditar_chave.py — Auditoria de NFe/CTe: XML (dentro de ZIPs) x CSV."""
from __future__ import annotations

import argparse
import csv
import random
import re
import sys
import unicodedata
import zipfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path
import xml.etree.ElementTree as ET

RE_CHAVE = re.compile(r"(?<!\d)\d{44}(?!\d)")
MODELO = {"55": "nfe", "57": "cte"}
EXCLUI = ("CANCEL", "EVENTO", "_CANC", "INUT")
RAIZES_OK = {"nfeProc", "NFe", "cteProc", "CTe"}
VAZIOS = {"", "<N/D>", "N/D"}

# Código CST PIS/COFINS -> (nome exibido, palavras esperadas na descrição do CSV)
CST_PIS_COFINS = {
    "01": ("tributável alíq. básica", ("tributavel", "basica")),
    "02": ("tributável alíq. diferenciada", ("diferenciada",)),
    "03": ("tributável por unidade", ("unidade",)),
    "04": ("monofásica alíq. zero", ("monofasic",)),
    "05": ("substituição tributária", ("substituicao",)),
    "06": ("alíquota zero", ("aliquota zero",)),
    "07": ("isenta", ("isent",)),
    "08": ("sem incidência", ("sem incidencia", "nao incidencia")),
    "09": ("suspensão", ("suspens",)),
    "49": ("outras saídas", ("outras",)),
    "50": ("crédito - receita tributada MI", ("tributada",)),
    "70": ("aquisição sem crédito", ("sem direito", "sem credito")),
    "71": ("aquisição isenta", ("isent",)),
    "72": ("aquisição com suspensão", ("suspens",)),
    "73": ("aquisição alíquota zero", ("aliquota zero",)),
    "74": ("aquisição sem incidência", ("sem incidencia", "nao incidencia")),
    "75": ("aquisição com ST", ("substituicao",)),
    "98": ("outras entradas", ("outras",)),
    "99": ("outras operações", ("outras",)),
}

# (rótulo, chave no XML, tipo de comparação, palavras-chave do cabeçalho do CSV)
COL_ITEM = ("numero do item",)
NFE_CAMPOS = [
    ("descricao", "descricao", "exato", ("descricao da mercadoria",)),
    ("ncm", "ncm", "digitos", ("codigo ncm",)),
    ("cfop", "cfop", "digitos", ("codigo cfop",)),
    ("valor", "valor", "num", ("valor da nota proporcional",)),
    ("desconto", "desconto", "num", ("valor dos descontos",)),
    ("icms_bc", "ICMS_vBC", "num", ("icms: base de calculo",)),
    ("icms_aliq", "ICMS_pICMS", "aliq", ("icms: aliquota",)),
    ("icms_valor", "ICMS_vICMS", "num", ("icms: valor do tributo",)),
    ("cst_pis", "PIS_CST", "cst", ("cst pis",)),
    ("pis_valor", "PIS_vPIS", "num", ("pis: valor do tributo",)),
    ("cst_cofins", "COFINS_CST", "cst", ("cst cofins",)),
    ("cofins_valor", "COFINS_vCOFINS", "num", ("cofins: valor do tributo",)),
    ("ipi_valor", "IPI_vIPI", "num", ("ipi: valor do tributo",)),
]
CTE_CAMPOS = [
    ("numero", "numero", "digitos", ("numero da nota",)),
    ("data", "data", "data", ("dia da emissao",)),
    ("emit_cnpj", "emit_cnpj", "digitos", ("cnpj do contribuinte",)),
    ("dest_cnpj", "dest_cnpj", "digitos", ("destinatario do ct-e: cnpj",)),
    ("uf_ini", "uf_ini", "txt", ("uf do inicio",)),
    ("mun_ini", "mun_ini", "txt", ("municipio do inicio",)),
    ("uf_fim", "uf_fim", "txt", ("uf do termino",)),
    ("mun_fim", "mun_fim", "txt", ("municipio do termino",)),
    ("cfop", "cfop", "digitos", ("codigo cfop",)),
    ("valor_total", "valor_total", "num", ("valor total",)),
    ("icms_bc", "ICMS_vBC", "num", ("icms: base de calculo",)),
    ("icms_aliq", "ICMS_pICMS", "aliq", ("icms: aliquota",)),
    ("icms_valor", "ICMS_vICMS", "num", ("icms: valor do tributo",)),
]


@dataclass
class Doc:
    tipo: str
    zip_path: Path
    nome: str


# ---------- Utilidades ----------
def norm(s: str) -> str:
    s = unicodedata.normalize("NFKD", s or "")
    return "".join(c for c in s if not unicodedata.combining(c)).lower().strip()


def local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def limpa(v: str | None) -> str:
    v = (v or "").strip().strip("'\"")
    return "" if v in VAZIOS else v


def num(v: str) -> float | None:
    try:
        return float((v or "0").replace(",", "."))
    except ValueError:
        return None


def so_digitos(v: str) -> str:
    return re.sub(r"\D", "", v or "").lstrip("0")


def valida_chave(chave: str) -> str:
    chave = limpa(chave)
    if not (len(chave) == 44 and chave.isdigit()):
        sys.exit("❌ Chave inválida: deve ter 44 dígitos numéricos.")
    return chave


def tipo_da_chave(chave: str) -> str | None:
    return MODELO.get(chave[20:22])


def comparar(tipo: str, x: str, c: str) -> bool | None:
    """True=ok, False=divergente, None=não comparável automaticamente."""
    if tipo == "exato":
        return x == c
    if tipo == "txt":
        return norm(x) == norm(c)
    if tipo == "digitos":
        return so_digitos(x) == so_digitos(c)
    if tipo == "data":
        y, m, d = (x[:10].split("-") + ["", "", ""])[:3]
        return f"{d}/{m}/{y}" == c
    if tipo in ("num", "aliq"):
        nx, nc = num(x), num(c)
        if nx is None or nc is None:
            return False
        if abs(nx - nc) < 0.005:
            return True
        return tipo == "aliq" and abs(nx / 100 - nc) < 0.0005  # CSV pode vir como fração
    if tipo == "cst":
        info = CST_PIS_COFINS.get(x.strip())
        if not info:
            return None
        m = re.match(r"\s*(\d+)", c)
        if m:
            return m.group(1) == x.strip()
        return True if all(p in norm(c) for p in info[1]) else None
    return x == c


# ---------- Índice dos ZIPs ----------
def indexar_zips(dirs: list[Path]) -> tuple[dict[str, Doc], dict[str, Doc]]:
    """Varre recursivamente os diretórios atrás de *.zip.
    Retorna (principais, cancelamentos/eventos) por chave; o tipo vem do modelo da chave."""
    princ: dict[str, Doc] = {}
    outros: dict[str, Doc] = {}
    zips = sorted({z.resolve() for d in dirs if d.is_dir() for z in d.rglob("*.zip")})
    for zp in zips:
        try:
            with zipfile.ZipFile(zp) as zf:
                for nome in zf.namelist():
                    if not nome.lower().endswith(".xml"):
                        continue
                    m = RE_CHAVE.search(Path(nome).name)
                    tipo = MODELO.get(m.group()[20:22]) if m else None
                    if not tipo:
                        continue
                    alvo = outros if any(k in nome.upper() for k in EXCLUI) else princ
                    alvo.setdefault(m.group(), Doc(tipo, zp, nome))
        except zipfile.BadZipFile:
            print(f"⚠️ ZIP corrompido: {zp.name}", file=sys.stderr)
    print(f"   {len(zips)} ZIP(s) lidos | {len(princ)} XML(s) principais | "
          f"{len(outros)} cancelamento(s)/evento(s)")
    return princ, outros


def ler_xml(doc: Doc) -> bytes:
    with zipfile.ZipFile(doc.zip_path) as zf:
        return zf.read(doc.nome)


# ---------- CSV ----------
def ler_csv(path: Path) -> tuple[list[str], list[dict]]:
    with open(path, "r", encoding="utf-8-sig", newline="") as f:
        amostra = f.read(4096)
        f.seek(0)
        try:
            delim = csv.Sniffer().sniff(amostra, delimiters=";,\t|").delimiter
        except csv.Error:
            delim = ";" if ";" in amostra else ","
        r = csv.DictReader(f, delimiter=delim)
        return list(r.fieldnames or []), list(r)


def achar_col(cols: list[str], palavras: tuple[str, ...]) -> str | None:
    for c in cols:
        n = norm(c)
        if all(p in n for p in palavras):
            return c
    return None


def agrupar_por_chave(cols: list[str], rows: list[dict]) -> dict[str, list[dict]]:
    cc = next((c for c in cols if norm(c).startswith("chave da nota")), None) \
        or next((c for c in cols if "chave" in norm(c)), None)
    if not cc:
        sys.exit("❌ Nenhuma coluna de chave encontrada no CSV.")
    g: dict[str, list[dict]] = defaultdict(list)
    for r in rows:
        g[limpa(r.get(cc))].append(r)
    return g


# ---------- Extração XML ----------
def grupo_campos(grp: ET.Element, prefixo: str, d: dict) -> None:
    for s in grp.iter():
        t = local(s.tag)
        if t in ("CST", "CSOSN"):
            d.setdefault(f"{prefixo}_CST", (s.text or "").strip())
        elif t in ("vBC", "pICMS", "vICMS", "vPIS", "vCOFINS", "vIPI"):
            d.setdefault(f"{prefixo}_{t}", (s.text or "").strip())


def extrair_nfe(xml: bytes) -> dict:
    root = ET.fromstring(xml)
    if local(root.tag) not in RAIZES_OK:
        raise ValueError(f"raiz inesperada: {local(root.tag)}")
    d: dict = {"numero": "", "serie": "", "data": "", "itens": []}
    for e in root.iter():
        t = local(e.tag)
        if t == "nNF" and not d["numero"]:
            d["numero"] = (e.text or "").strip()
        elif t == "serie" and not d["serie"]:
            d["serie"] = (e.text or "").strip()
        elif t in ("dhEmi", "dEmi") and not d["data"]:
            d["data"] = (e.text or "").strip()
        elif t == "det":
            it = {"n": e.get("nItem", "")}
            for s in e.iter():
                st = local(s.tag)
                if st == "xProd":
                    it["descricao"] = (s.text or "").strip()
                elif st == "NCM":
                    it["ncm"] = (s.text or "").strip()
                elif st == "CFOP":
                    it["cfop"] = (s.text or "").strip()
                elif st == "vProd":
                    it.setdefault("valor", (s.text or "").strip())
                elif st == "vDesc":
                    it.setdefault("desconto", (s.text or "").strip())
                elif st in ("ICMS", "PIS", "COFINS", "IPI"):
                    grupo_campos(s, st, it)
            d["itens"].append(it)
    return d


def extrair_cte(xml: bytes) -> dict:
    root = ET.fromstring(xml)
    if local(root.tag) not in RAIZES_OK:
        raise ValueError(f"raiz inesperada: {local(root.tag)}")
    mapa = {"nCT": "numero", "serie": "serie", "dhEmi": "data", "vTPrest": "valor_total",
            "CFOP": "cfop", "UFIni": "uf_ini", "UFFim": "uf_fim",
            "xMunIni": "mun_ini", "xMunFim": "mun_fim"}
    d: dict = {"chaves_ref": {}, "chave_xml": ""}
    for e in root.iter():
        t = local(e.tag)
        if t in mapa:
            d.setdefault(mapa[t], (e.text or "").strip())
        elif t in ("emit", "dest"):
            for s in e.iter():
                if local(s.tag) in ("CNPJ", "CPF"):
                    d.setdefault(f"{t}_cnpj", (s.text or "").strip())
                    break
        elif t == "ICMS" and "ICMS_CST" not in d:
            grupo_campos(e, "ICMS", d)
        elif t == "infCte":
            d["chave_xml"] = e.get("Id", "").replace("CTe", "")
        elif e.text and RE_CHAVE.fullmatch(e.text.strip()):
            d["chaves_ref"].setdefault(e.text.strip(), t)  # chave -> tag de origem
    d["chaves_ref"].pop(d["chave_xml"], None)              # remove a chave do próprio CT-e
    return d


# ---------- Impressão ----------
def fmt_xml(tipo: str, x: str) -> str:
    if tipo == "cst" and x.strip() in CST_PIS_COFINS:
        return f"{x.strip()} ({CST_PIS_COFINS[x.strip()][0]})"
    return x or "∅"


def linha(rot: str, tipo: str, x: str, c: str | None, col: str | None = None) -> bool:
    """Imprime 'rótulo: CSV=... | XML=... status'. Retorna True se divergente."""
    xs = fmt_xml(tipo, x)
    if c is None:
        print(f"    {rot:12}: CSV=— (coluna não localizada) | XML={xs}")
        return False
    r = comparar(tipo, x, c)
    st = "✅" if r is True else "❌ DIVERGENTE" if r is False else "ℹ️ conferir manualmente"
    print(f"    {rot:12}: CSV={c or '∅'} | XML={xs} {st}")
    if col:
        print(f"                  ↳ coluna CSV: {col}")
    return r is False


# ---------- Auditorias ----------
def auditar_nfe(chave: str, doc: Doc, rows: list[dict], cols: list[str]) -> int:
    x = extrair_nfe(ler_xml(doc))
    print(f"\n{'=' * 80}\nNFe {chave}\nXML: {doc.zip_path.name} :: {doc.nome}\n{'=' * 80}")
    print(f"Número: {x['numero']} | Série: {x['serie']} | Data: {x['data'][:10]} | Itens XML: {len(x['itens'])}")
    c_item = achar_col(cols, COL_ITEM)
    if not c_item:
        print("❌ Coluna de número do item não encontrada no CSV.")
        return 1
    colmap = {rot: achar_col(cols, kw) for rot, _, _, kw in NFE_CAMPOS}
    csv_item = {limpa(r.get(c_item)): r for r in rows}
    div = 0
    for it in x["itens"]:
        print(f"\n  Item {it['n']}")
        r = csv_item.get(it["n"])
        if not r:
            print("    ⚠️ NÃO encontrado no CSV.")
            div += 1
            continue
        for rot, xk, tipo, _ in NFE_CAMPOS:
            col = colmap[rot]
            c = None if col is None else limpa(r.get(col))
            div += linha(rot, tipo, it.get(xk, ""), c)
    nums_xml = {i["n"] for i in x["itens"]}
    for n, r in csv_item.items():
        if n not in nums_xml:
            dc = colmap["descricao"]
            print(f"\n  📋 Só no CSV — Item {n}: {limpa(r.get(dc)) if dc else ''}")
    print(f"\n  Resultado: {'✅ sem divergências' if not div else f'❌ {div} divergência(s)'}")
    return int(div > 0)


def auditar_cte(chave: str, doc: Doc, rows: list[dict], cols: list[str]) -> int:
    x = extrair_cte(ler_xml(doc))
    print(f"\n{'=' * 80}\nCTe {chave}\nXML: {doc.zip_path.name} :: {doc.nome}\n{'=' * 80}")
    print(f"Série: {x.get('serie', '')} | {x.get('mun_ini', '')}/{x.get('uf_ini', '')} → "
          f"{x.get('mun_fim', '')}/{x.get('uf_fim', '')} | "
          f"Chaves referenciadas no XML: {len(x['chaves_ref'])}")
    if not rows:
        print("⚠️ Chave não encontrada no CSV.")
        return 1
    if len(rows) > 1:
        print(f"ℹ️ {len(rows)} linhas no CSV para esta chave; usando a primeira.")
    row = rows[0]
    div = 0
    for rot, xk, tipo, kw in CTE_CAMPOS:
        col = achar_col(cols, kw)
        div += linha(rot, tipo, x.get(xk, ""), None if col is None else limpa(row.get(col)))

    # chave_nfe: chave do próprio documento
    col_chave = achar_col(cols, ("chave da nota fiscal eletronica",))
    csv_chave = limpa(row.get(col_chave)) if col_chave else None
    div += linha("chave_nfe", "exato", x["chave_xml"] or chave, csv_chave, col_chave)

    # chaves_acesso: documentos referenciados
    col_ref = achar_col(cols, ("inf. nfe", "chave de acesso"))
    if col_ref:
        csv_set = {k for k in re.split(r"[,\s;]+", limpa(row.get(col_ref))) if k}
        xml_set = set(x["chaves_ref"])
        ok = csv_set == xml_set
        print(f"    {'chaves_acesso':12}: CSV={len(csv_set)} chaves | XML={len(xml_set)} chaves "
              f"{'✅' if ok else '❌ DIVERGENTE'}")
        print(f"                  ↳ coluna CSV: {col_ref}")
        for k in sorted(xml_set ^ csv_set):
            lado = "só XML" if k in xml_set else "só CSV"
            tag = x["chaves_ref"].get(k, "—")
            mod = MODELO.get(k[20:22], k[20:22]).upper()
            print(f"        {lado}: {k} (modelo {mod}, tag XML: {tag})")
        div += not ok
    print(f"\n  Resultado: {'✅ sem divergências' if not div else f'❌ {div} divergência(s)'}")
    return int(div > 0)


def auditar_cancelado(chave: str, doc: Doc, rows: list[dict], cols: list[str]) -> int:
    print(f"\n{'=' * 80}\n{doc.tipo.upper()} {chave}\nXML: {doc.zip_path.name} :: {doc.nome}\n{'=' * 80}")
    col = achar_col(cols, ("cancelada",))
    val = limpa(rows[0].get(col)) if rows and col else "?"
    ok = norm(val) in ("sim", "s", "true")
    print(f"  Só existe XML de cancelamento/evento. CSV 'Cancelada' = {val} "
          f"{'✅ consistente' if ok else '❌ INCONSISTENTE'}")
    return int(not ok)


def auditar(chave, princ, outros, grupos, cols) -> int:
    rows = grupos.get(chave, [])
    if chave in princ:
        doc = princ[chave]
        fn = auditar_nfe if doc.tipo == "nfe" else auditar_cte
        try:
            return fn(chave, doc, rows, cols)
        except (ET.ParseError, ValueError) as e:
            print(f"❌ {chave}: XML inválido ({e})")
            return 1
    if chave in outros:
        return auditar_cancelado(chave, outros[chave], rows, cols)
    print(f"❌ {chave}: XML não encontrado nos ZIPs.")
    return 1


# ---------- Seleção aleatória ----------
def selecionar(grupos, cols, princ, n, seed, tipo, min_itens) -> list[str]:
    c_item = achar_col(cols, COL_ITEM)
    cand = []
    for chave, rows in grupos.items():
        if len(chave) != 44 or chave not in princ:
            continue
        t = tipo_da_chave(chave)
        if tipo and t != tipo:
            continue
        if min_itens and t == "nfe":
            qtd = sum(1 for r in rows if limpa(r.get(c_item or "")) not in ("", "0"))
            if qtd < min_itens:
                continue
        cand.append(chave)
    cand.sort()
    return random.Random(seed).sample(cand, min(n, len(cand)))


def main() -> None:
    p = argparse.ArgumentParser(
        description="Audita chaves NFe/CTe comparando o XML (dentro dos ZIPs) com o CSV.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""\
exemplos:
  # uma chave (NFe ou CTe; o tipo vem do modelo da chave)
  %(prog)s 35240647960950012057550020001270621082121017 documentos_fiscais-nfes.csv
  %(prog)s 35240300233065000187570520004731931004731930 documentos_fiscais-ctes.csv

  # 5 chaves aleatórias, reproduzíveis com a mesma semente
  %(prog)s -n 5 -s 42 documentos_fiscais-nfes.csv
  %(prog)s -n 5 -s 42 documentos_fiscais-ctes.csv

  # NFes sorteadas com no mínimo 3 itens
  %(prog)s -n 10 -s 7 -z 3 documentos_fiscais-nfes.csv

  # ZIPs em pastas específicas (DocsFiscais, DadosAdicionais, etc.)
  %(prog)s -d DocsFiscais-NFe -d DocsFiscais-CTe CHAVE documentos_fiscais-nfes.csv
  %(prog)s -d ../2024Trim03 -n 5 -s 1 ../2024Trim03/documentos_fiscais-nfes.csv

  # sem -d, procura *.zip recursivamente a partir do diretório atual (ou de -b)

código de saída: 0 = sem divergências; 1 = divergência ou erro.
""",
    )
    p.add_argument("args", nargs="+", metavar="[CHAVE] CSV",
                   help="chave de 44 dígitos (omitir com -n) e caminho do CSV")
    p.add_argument("-n", type=int, metavar="N", help="auditar N chaves aleatórias")
    p.add_argument("-s", "--seed", type=int, default=0, help="semente do sorteio (padrão 0)")
    p.add_argument("-z", "--min-itens", type=int, default=0, metavar="Z",
                   help="NFe: só sortear notas com ao menos Z itens")
    p.add_argument("-t", "--tipo", choices=["nfe", "cte"],
                   help="filtra o tipo no modo -n (padrão: deduzido do nome do CSV)")
    p.add_argument("-d", "--dir", action="append", type=Path, metavar="DIR",
                   help="pasta com ZIPs, busca recursiva; pode repetir (padrão: --base)")
    p.add_argument("-b", "--base", type=Path, default=Path.cwd(),
                   help="pasta de busca quando -d não é usado (padrão: diretório atual)")
    a = p.parse_args()

    if a.n:
        if len(a.args) != 1:
            p.error("com -n informe apenas o CSV")
        csv_path, chave = Path(a.args[0]), None
    else:
        if len(a.args) != 2:
            p.error("informe CHAVE e CSV")
        chave, csv_path = valida_chave(a.args[0]), Path(a.args[1])
    if not csv_path.exists():
        sys.exit(f"❌ CSV não encontrado: {csv_path}")

    cols, rows = ler_csv(csv_path)
    grupos = agrupar_por_chave(cols, rows)
    print("🔎 Indexando ZIPs...")
    princ, outros = indexar_zips(a.dir or [a.base])

    if chave:
        chaves = [chave]
    else:
        if a.tipo is None:
            nome = csv_path.name.lower()
            a.tipo = "cte" if "cte" in nome else "nfe" if "nfe" in nome else None
        chaves = selecionar(grupos, cols, princ, a.n, a.seed, a.tipo, a.min_itens)
        print(f"🎲 {len(chaves)} chave(s) (seed={a.seed}, tipo={a.tipo}, min_itens={a.min_itens})")

    total = sum(auditar(k, princ, outros, grupos, cols) for k in chaves)
    if len(chaves) > 1:
        print(f"\n{'#' * 80}\nResumo: {len(chaves)} auditadas, {total} com divergência.")
    sys.exit(1 if total else 0)


if __name__ == "__main__":
    main()
