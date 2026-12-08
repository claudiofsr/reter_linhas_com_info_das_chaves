#!/usr/bin/env python3
"""diagnostico_xml.py - confronta documentos_fiscais-ctes.csv com os XML (fonte da verdade).

Somente leitura. Le os XML soltos e os de dentro de .zip (inclusive zips aninhados), sem extrair.
Imprime apenas contagens. Chaves so sao gravadas se pedido com --saida (dado sigiloso).

Uso:
    python3 diagnostico_xml.py [PASTA] [--faltantes ARQ.txt ...] [--saida ARQ.csv] [-j N]

  PASTA        raiz dos XML/zips e de documentos_fiscais-ctes.csv (padrao: pasta atual)
  --faltantes  .txt de chaves faltantes (uma por linha) a explicar; pode repetir
"""

from __future__ import annotations

import argparse
import csv
import io
import os
import re
import sys
import zipfile
from collections import Counter, defaultdict
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path
from xml.etree import ElementTree as ET

COL1 = "Chave da Nota Fiscal Eletrônica : NF Item (Todos)"
COL2 = "Inf. NFe - Chave de acesso da NF-e : ConhecimentoInformacaoNFe"
CSV_CTES = "documentos_fiscais-ctes.csv"

CHAVE = re.compile(r"(?<!\d)\d{44}(?!\d)")
ID_NFE = re.compile(rb'<infNFe[^>]*\sId="NFe(\d{44})"')
EV_CTE = re.compile(rb"<chCTe>(\d{44})</chCTe>")
EV_TIPO = re.compile(rb"<tpEvento>(\d+)</tpEvento>")
EV_DESC = re.compile(rb"<descEvento>([^<]*)</descEvento>")
EV_DET = re.compile(rb"<detEvento[^>]*>\s*<(\w+)")
RAIZES_CTE = {"infCte", "infGTVe", "infCTeOS", "infCteOS"}
PROFUNDIDADE_ZIP = 4


def modelo(chave: str) -> str:
    return chave[20:22]


def milhares(n: int) -> str:
    return f"{n:,}".replace(",", ".")


def local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


# --------------------------------------------------------------------------- #
# Leitura dos XML (executada em processos filhos)
# --------------------------------------------------------------------------- #
class Acumulado:
    def __init__(self) -> None:
        self.cte_refs: dict[str, set[tuple[str, str]]] = {}  # CT-e -> {(pai/tag, chave citada)}
        self.livres: dict[str, set[str]] = {}  # CT-e -> chaves em texto livre/atributos
        self.chaves_evento: dict[str, set[str]] = defaultdict(set)  # CT-e -> chaves citadas em eventos
        self.liga_evento: dict[tuple[str, str], set[str]] = defaultdict(set)  # (CT-e, outra chave) -> tpEvento
        self.descricao_evento: dict[str, set[str]] = defaultdict(set)  # tpEvento -> 'descEvento / tag'
        self.nfe_proprias: set[str] = set()
        self.eventos: dict[str, Counter[str]] = defaultdict(Counter)
        self.contadores: Counter[str] = Counter()

    def mesclar(self, outro: Acumulado) -> None:
        for cte, refs in outro.cte_refs.items():
            if cte in self.cte_refs:
                self.contadores["CT-e repetidos entre arquivos"] += 1
            self.cte_refs.setdefault(cte, set()).update(refs)
        for cte, ks in outro.livres.items():
            self.livres.setdefault(cte, set()).update(ks)
        for cte, ks in outro.chaves_evento.items():
            self.chaves_evento[cte] |= ks
        for par, tipos in outro.liga_evento.items():
            self.liga_evento[par] |= tipos
        for tipo, descricoes in outro.descricao_evento.items():
            self.descricao_evento[tipo] |= descricoes
        self.nfe_proprias |= outro.nfe_proprias
        for cte, tipos in outro.eventos.items():
            self.eventos[cte].update(tipos)
        self.contadores.update(outro.contadores)


def extrair_cte(raiz: ET.Element) -> tuple[str, set[tuple[str, str]], set[str]] | None:
    """Devolve (chave propria, {(pai/tag, chave citada)}) lendo todos os textos de 44 digitos."""
    propria = ""
    refs: set[tuple[str, str]] = set()
    livres: set[str] = set()
    pilha: list[tuple[ET.Element, str]] = [(raiz, "")]
    while pilha:
        el, pai = pilha.pop()
        nome = local(el.tag)
        ident = el.attrib.get("Id", "")
        if nome in RAIZES_CTE and (m := CHAVE.search(ident)):
            propria = m.group(0)
        texto = (el.text or "").strip()
        if len(texto) == 44 and texto.isdigit():
            refs.add((f"{pai}/{nome}", texto))
        else:
            livres.update(CHAVE.findall(texto))
        for atributo, valor in el.attrib.items():
            if not (atributo == "Id" and nome in RAIZES_CTE):
                livres.update(CHAVE.findall(valor))
        pilha.extend((filho, nome) for filho in el)
    if not propria:
        return None
    return propria, {(ctx, k) for ctx, k in refs if k != propria}, livres - {propria}


def processar_xml(dados: bytes, acc: Acumulado) -> None:
    c = acc.contadores
    if b"<infEvento" in dados:
        if m := EV_CTE.search(dados):
            tipo = EV_TIPO.search(dados)
            cte = m.group(1).decode()
            acc.eventos[cte][tipo.group(1).decode() if tipo else "?"] += 1
            desc, det = EV_DESC.search(dados), EV_DET.search(dados)
            acc.descricao_evento[tipo.group(1).decode() if tipo else "?"].add(
                f"{desc.group(1).decode('utf-8', 'replace') if desc else '?'} / {det.group(1).decode() if det else '?'}"
            )
            outras = set(CHAVE.findall(dados.decode("utf-8", "replace"))) - {cte}
            acc.chaves_evento[cte].update(outras)
            for outra in outras:
                acc.liga_evento[(cte, outra)].add(tipo.group(1).decode() if tipo else "?")
            c["eventos de CT-e"] += 1
        else:
            c["eventos de NF-e/outros"] += 1
    elif b"<infCte" in dados or b"<infGTVe" in dados or b"<infCTeOS" in dados:
        try:
            achado = extrair_cte(ET.fromstring(dados))
        except ET.ParseError:
            c["XML de CT-e ilegivel"] += 1
            return
        if achado is None:
            c["XML de CT-e sem chave propria"] += 1
            return
        chave, refs, livres = achado
        c["XML de CT-e"] += 1
        acc.cte_refs.setdefault(chave, set()).update(refs)
        acc.livres.setdefault(chave, set()).update(livres)
    elif m := ID_NFE.search(dados):
        c["XML de NF-e"] += 1
        acc.nfe_proprias.add(m.group(1).decode())
    else:
        c["XML de outro tipo"] += 1


def varrer_zip(origem: zipfile.ZipFile, acc: Acumulado, nivel: int) -> None:
    for info in origem.infolist():
        if info.is_dir():
            continue
        nome = info.filename.lower()
        if nome.endswith(".xml"):
            processar_xml(origem.read(info), acc)
        elif nome.endswith(".zip") and nivel < PROFUNDIDADE_ZIP:
            try:
                with zipfile.ZipFile(io.BytesIO(origem.read(info))) as interno:
                    varrer_zip(interno, acc, nivel + 1)
            except zipfile.BadZipFile:
                acc.contadores["zips ilegiveis"] += 1


def processar_arquivo(caminho: str) -> Acumulado:
    acc = Acumulado()
    try:
        if caminho.lower().endswith(".zip"):
            with zipfile.ZipFile(caminho) as z:
                varrer_zip(z, acc, 1)
            acc.contadores["zips lidos"] += 1
        else:
            processar_xml(Path(caminho).read_bytes(), acc)
    except (zipfile.BadZipFile, OSError):
        acc.contadores["arquivos ilegiveis"] += 1
    return acc


def coletar_arquivos(pasta: Path) -> list[str]:
    return sorted(
        str(p)
        for p in pasta.rglob("*")
        if p.is_file() and p.suffix.lower() in {".zip", ".xml"}
    )


# --------------------------------------------------------------------------- #
# CSV de CT-es
# --------------------------------------------------------------------------- #
def ler_csv_ctes(caminho: Path) -> tuple[set[str], set[tuple[str, str]], Counter[str]]:
    """(chaves da coluna 1, pares (col.1, chave da col.2), contagem de linhas por chave col.2)."""
    csv.field_size_limit(2**31 - 1)
    col1: set[str] = set()
    pares: set[tuple[str, str]] = set()
    citacoes: Counter[str] = Counter()
    with caminho.open(newline="", encoding="utf-8-sig", errors="replace") as f:
        leitor = csv.reader(f, delimiter=";")
        cab = [h.strip() for h in next(leitor, [])]
        i1, i2 = cab.index(COL1), cab.index(COL2)
        for linha in leitor:
            if len(linha) <= max(i1, i2):
                continue
            k1 = re.sub(r"\D", "", linha[i1])
            if len(k1) != 44:
                continue
            col1.add(k1)
            for k in set(CHAVE.findall(linha[i2])):
                if k != k1:
                    pares.add((k1, k))
                    citacoes[k] += 1
    return col1, pares, citacoes


# --------------------------------------------------------------------------- #
# Union-find
# --------------------------------------------------------------------------- #
class Uniao:
    def __init__(self, arestas) -> None:
        self.pai: dict[str, str] = {}
        for a, b in arestas:
            self.pai[self.raiz(a)] = self.raiz(b)

    def raiz(self, x: str) -> str:
        self.pai.setdefault(x, x)
        while self.pai[x] != x:
            self.pai[x] = self.pai[self.pai[x]]
            x = self.pai[x]
        return x

    def mesma(self, a: str, b: str) -> bool:
        return a in self.pai and b in self.pai and self.raiz(a) == self.raiz(b)


# --------------------------------------------------------------------------- #
# Relatorios
# --------------------------------------------------------------------------- #
def rotulo(m: str) -> str:
    return {"55": "NF-e", "57": "CT-e"}.get(m, f"mod.{m}")


def relatar_tags(xml: Acumulado) -> None:
    ctes_por_tag: dict[tuple[str, str], set[str]] = defaultdict(set)
    ocorrencias: Counter[tuple[str, str]] = Counter()
    for cte, refs in xml.cte_refs.items():
        for ctx, k in refs:
            chave = (ctx, rotulo(modelo(k)))
            ocorrencias[chave] += 1
            ctes_por_tag[chave].add(cte)
    print("[2] Onde cada chave citada aparece nos XML de CT-e (pai/tag -> modelo citado)")
    print(f"  {'pai/tag':<44}{'citado':>8}{'ocorrencias':>13}{'CT-es':>9}")
    for (ctx, mod), n in sorted(ocorrencias.items(), key=lambda x: -x[1]):
        print(f"  {ctx:<44}{mod:>8}{milhares(n):>13}{milhares(len(ctes_por_tag[(ctx, mod)])):>9}")
    print()


def relatar_verdade(
    xml: Acumulado, col1: set[str], pares_csv: set[tuple[str, str]], divergencias: list[list[str]]
) -> None:
    xml_ctes = set(xml.cte_refs)
    arestas_xml = {
        tuple(sorted((c, k)))
        for c, refs in xml.cte_refs.items()
        for _, k in refs
        if modelo(k) == "57"
    }
    nfe_xml = {(c, k) for c, refs in xml.cte_refs.items() for _, k in refs if modelo(k) == "55"}
    uniao_xml = Uniao(arestas_xml)
    nfes_comp: dict[str, set[str]] = defaultdict(set)
    for c, n in nfe_xml:
        nfes_comp[uniao_xml.raiz(c)].add(n)
    fecho_xml = {(c, n) for c in xml_ctes for n in nfes_comp.get(uniao_xml.raiz(c), ())}

    csv_nfe = {(a, b) for a, b in pares_csv if modelo(a) == "57" and modelo(b) == "55"}
    csv_cte = {tuple(sorted(p)) for p in pares_csv if modelo(p[0]) == modelo(p[1]) == "57"}
    uniao_csv = Uniao(csv_cte)
    nfes_comp_csv: dict[str, set[str]] = defaultdict(set)
    for c, n in csv_nfe:
        nfes_comp_csv[uniao_csv.raiz(c)].add(n)

    def contexto(a: str, b: str) -> str:
        tags = {ctx for x, y in ((a, b), (b, a)) for ctx, k in xml.cte_refs.get(x, ()) if k == y}
        if tags:
            return "tag:" + "|".join(sorted(tags))
        if b in xml.livres.get(a, ()) or a in xml.livres.get(b, ()):
            return "texto livre/atributo"
        if b in xml.chaves_evento.get(a, ()) or a in xml.chaves_evento.get(b, ()):
            return "evento"
        return "nenhum"

    print("[3] CSV x XML (a verdade)")
    print(f"  CT-es com XML proprio              : {milhares(len(xml_ctes))}")
    print(f"  CT-es na coluna 1 do CSV           : {milhares(len(col1))}")
    print(f"    em ambos                         : {milhares(len(xml_ctes & col1))}")
    print(f"    so no XML (read-xml nao gerou)   : {milhares(len(xml_ctes - col1))}")
    print(f"    so no CSV (sem XML nesta pasta)  : {milhares(len(col1 - xml_ctes))}\n")

    print("  CT-e -> NF-e")
    print(f"    pares no CSV                                     : {milhares(len(csv_nfe))}")
    print(f"      citados direto no XML do proprio CT-e          : {milhares(len(csv_nfe & nfe_xml))}")
    print(f"      so pelo fecho da componente (CT-e<->CT-e no XML): {milhares(len((csv_nfe & fecho_xml) - nfe_xml))}")
    print(f"      SEM respaldo no XML (possivel correlacao falsa)  : {milhares(len(csv_nfe - fecho_xml))}")
    esperados = {(c, n) for c, n in fecho_xml if n in xml.nfe_proprias}
    ausentes = esperados - csv_nfe
    cobertos = {(c, n) for c, n in ausentes if n in nfes_comp_csv.get(uniao_csv.raiz(c), ())}
    print(f"    pares do XML (fecho) com NF-e que tem XML          : {milhares(len(esperados))}")
    print(f"      ausentes das colunas do CSV                      : {milhares(len(ausentes))}")
    print(f"        cobertos pelo fecho do grafo do CSV (Rust)     : {milhares(len(cobertos))}")
    print(f"        NAO cobertos nem pelo fecho do Rust            : {milhares(len(ausentes - cobertos))}")
    for c, n in sorted(ausentes):
        divergencias.append(["cte->nfe ausente do CSV", c, n, "coberto pelo fecho do CSV" if (c, n) in cobertos else "NAO coberto", ""])
    print()

    print("  CT-e <-> CT-e")
    print(f"    arestas no CSV                                   : {milhares(len(csv_cte))}")
    print(f"      citadas direto no XML (tag de 44 digitos)      : {milhares(len(csv_cte & arestas_xml))}")
    mesma = [(a, b) for a, b in csv_cte - arestas_xml if uniao_xml.mesma(a, b)]
    print(f"      so pela componente do XML                      : {milhares(len(mesma))}")
    sem = [(a, b) for a, b in csv_cte - arestas_xml if not uniao_xml.mesma(a, b)]
    por_ctx = Counter(contexto(a, b).split(":")[0] for a, b in sem)
    print(f"      NAO explicadas pelas tags (nem componente)       : {milhares(len(sem))}")
    for rot, n in sorted(por_ctx.items()):
        print(f"          {rot:<44}: {milhares(n)}")
    tipos_evento: Counter[str] = Counter()
    for a, b in sem:
        tipos_evento.update(xml.liga_evento.get((a, b), set()) | xml.liga_evento.get((b, a), set()))
    for tipo, n in sorted(tipos_evento.items()):
        print(f"          tpEvento {tipo:<35}: {milhares(n)}")
        for descricao in sorted(xml.descricao_evento.get(tipo, ())):
            print(f"              descEvento / detEvento: {descricao}")
    perdidas = sum(1 for a, b in arestas_xml if not uniao_csv.mesma(a, b))
    print(f"    arestas do XML que o CSV nao liga (nem transitiva) : {milhares(perdidas)}\n")
    for a, b in sem:
        tipos = xml.liga_evento.get((a, b), set()) | xml.liga_evento.get((b, a), set())
        divergencias.append(["cte<->cte sem tag", a, b, contexto(a, b), "|".join(sorted(tipos))])


def explicar_faltantes(
    arq: Path, xml: Acumulado, col1: set[str], citacoes_csv: Counter[str], destino: list[list[str]]
) -> None:
    chaves = [k for k in (CHAVE.search(linha) for linha in arq.read_text(encoding="utf-8").splitlines()) if k]
    chaves = [k.group(0) for k in chaves]
    citantes: dict[str, set[str]] = defaultdict(set)
    tags: dict[str, set[str]] = defaultdict(set)
    for cte, refs in xml.cte_refs.items():
        for ctx, k in refs:
            citantes[k].add(cte)
            tags[k].add(ctx)

    categorias: Counter[str] = Counter()
    tags_citacao: Counter[str] = Counter()
    for k in chaves:
        proprio, citado, no_col1 = k in xml.cte_refs, bool(citantes[k]), k in col1
        if proprio and not no_col1:
            cat = "C) TEM XML proprio mas nao esta na coluna 1 do CSV (falha do read-xml?)"
        elif proprio:
            cat = "D) tem XML proprio e esta na coluna 1 (nao deveria faltar)"
        elif citado:
            cat = "A) sem XML proprio, citado por XML de CT-e (so referenciado)"
            tags_citacao.update(tags[k])
        else:
            cat = "B) sem XML proprio e nao citado por nenhum XML de CT-e"
        categorias[cat] += 1
        destino.append(
            [
                arq.name, k, str(int(proprio)), str(len(citantes[k])),
                "|".join(sorted(tags[k])), str(int(no_col1)), str(citacoes_csv.get(k, 0)),
                "|".join(f"{t}={n}" for t, n in sorted(xml.eventos.get(k, {}).items())),
            ]
        )

    print(f"  {arq.name}: {milhares(len(chaves))} chave(s)")
    for cat, n in sorted(categorias.items()):
        print(f"    {cat:<78}{milhares(n):>8}")
    for tag, n in tags_citacao.most_common():
        print(f"      citado em {tag:<40}{milhares(n):>8}")
    com_evento = sum(1 for k in chaves if k in xml.eventos)
    print(f"    com evento (cancelamento etc.) nos XML{'':<40}{milhares(com_evento):>8}\n")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("pasta", nargs="?", default=".")
    ap.add_argument("--faltantes", action="append", default=[], metavar="ARQ.txt")
    ap.add_argument("--saida", metavar="ARQ.csv", help="grava as chaves faltantes explicadas (sigiloso)")
    ap.add_argument("--divergencias", metavar="ARQ.csv", help="grava as divergencias de [3] (sigiloso)")
    ap.add_argument("-j", "--jobs", type=int, default=os.cpu_count() or 1)
    op = ap.parse_args()

    pasta = Path(op.pasta)
    caminho_csv = pasta / CSV_CTES
    if not caminho_csv.exists():
        sys.exit(f"{CSV_CTES} nao encontrado em {pasta.resolve()}")
    arquivos = coletar_arquivos(pasta)
    if not arquivos:
        sys.exit(f"Nenhum .zip/.xml encontrado em {pasta.resolve()}")

    print(f"[1] XML (lendo {milhares(len(arquivos))} arquivo(s)/zip(s) com {op.jobs} processo(s))")
    xml = Acumulado()
    with ProcessPoolExecutor(max_workers=op.jobs) as pool:
        for parcial in pool.map(processar_arquivo, arquivos, chunksize=1):
            xml.mesclar(parcial)
    for nome, n in sorted(xml.contadores.items()):
        print(f"  {nome}: {milhares(n)}")
    print(f"  CT-es unicos (chave propria): {milhares(len(xml.cte_refs))}")
    print(f"  NF-es unicas (chave propria): {milhares(len(xml.nfe_proprias))}\n")

    col1, pares_csv, citacoes = ler_csv_ctes(caminho_csv)
    relatar_tags(xml)
    divergencias: list[list[str]] = []
    relatar_verdade(xml, col1, pares_csv, divergencias)

    if op.divergencias:
        with open(op.divergencias, "w", newline="", encoding="utf-8") as f:
            w = csv.writer(f, delimiter=";")
            w.writerow(["tipo", "chave_a", "chave_b", "classe", "eventos"])
            w.writerows(divergencias)
        print(f"  Gravado <{Path(op.divergencias).resolve()}> (contem chaves: dado sigiloso).\n")

    if op.faltantes:
        print("[4] Chaves faltantes explicadas pelos XML")
        linhas: list[list[str]] = []
        for arq in op.faltantes:
            explicar_faltantes(Path(arq), xml, col1, citacoes, linhas)
        if op.saida:
            with open(op.saida, "w", newline="", encoding="utf-8") as f:
                w = csv.writer(f, delimiter=";")
                w.writerow(["arquivo", "chave", "xml_proprio", "ctes_que_citam", "tags",
                            "na_coluna1_csv", "linhas_csv_que_citam", "eventos"])
                w.writerows(linhas)
            print(f"  Gravado <{Path(op.saida).resolve()}> (contem chaves: dado sigiloso).")


if __name__ == "__main__":
    main()
