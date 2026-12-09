#!/usr/bin/env python3
"""
auditar_chave_v3.py — Auditoria inteligente item a item.
Compara cada número de item do XML com a linha correspondente no CSV.
"""

import sys
import os
import zipfile
import csv
from pathlib import Path
import xml.etree.ElementTree as ET

def encontrar_xml_principal(chave: str, dirs_zips: list[Path]) -> tuple[str, str, bytes] | None:
    chave = chave.strip().strip("'\"")
    if len(chave) != 44 or not chave.isdigit():
        print(f"❌ Chave inválida: deve ter 44 dígitos numéricos.")
        sys.exit(1)

    for dir_zip in dirs_zips:
        if not dir_zip.exists():
            continue
        
        tipo_dir = 'NFe' if 'NFe' in dir_zip.name else 'CTe' if 'CTe' in dir_zip.name else 'Outro'
        
        for zip_path in sorted(dir_zip.glob('*.zip')):
            try:
                with zipfile.ZipFile(zip_path, 'r') as zf:
                    for nome_arquivo in zf.namelist():
                        if not nome_arquivo.lower().endswith('.xml') or 'EVENTO' in nome_arquivo.upper():
                            continue
                        
                        conteudo = zf.read(nome_arquivo)
                        if chave.encode() in conteudo:
                            texto_inicio = conteudo[:500].decode('utf-8', errors='ignore')
                            if '<nfeProc' in texto_inicio or '<NFe' in texto_inicio or '<cteProc' in texto_inicio or '<CTe' in texto_inicio:
                                return (tipo_dir, nome_arquivo, conteudo)
            except Exception:
                continue
    return None

def extrair_texto_xml(root: ET.Element, tag: str) -> str:
    for elem in root.iter():
        tag_local = elem.tag.split('}')[-1] if '}' in elem.tag else elem.tag
        if tag_local == tag:
            return (elem.text or '').strip()
    return ''

def extrair_campos_nfe(xml_content: bytes) -> dict:
    root = ET.fromstring(xml_content)
    dados = {
        'chave': '',
        'numero': extrair_texto_xml(root, 'nNF'),
        'serie': extrair_texto_xml(root, 'serie'),
        'data_emissao': extrair_texto_xml(root, 'dhEmi') or extrair_texto_xml(root, 'dEmi'),
        'itens': [],
    }
    
    for elem in root.iter():
        tag_local = elem.tag.split('}')[-1] if '}' in elem.tag else elem.tag
        if tag_local == 'infNFe':
            dados['chave'] = elem.get('Id', '').replace('NFe', '')
            break
    
    for elem in root.iter():
        tag_local = elem.tag.split('}')[-1] if '}' in elem.tag else elem.tag
        if tag_local == 'det':
            item = {'numero_item': elem.get('nItem', ''), 'descricao': '', 'ncm': '', 'valor': ''}
            for sub in elem.iter():
                sub_tag = sub.tag.split('}')[-1] if '}' in sub.tag else sub.tag
                if sub_tag == 'xProd': item['descricao'] = (sub.text or '').strip()
                elif sub_tag == 'NCM': item['ncm'] = (sub.text or '').strip()
                elif sub_tag == 'vProd': item['valor'] = (sub.text or '').strip()
            dados['itens'].append(item)
    
    return dados

def buscar_itens_no_csv(chave: str, csv_path: Path) -> list[dict]:
    chave = chave.strip().strip("'\"")
    if not csv_path.exists():
        return []
    
    itens_csv = []
    with open(csv_path, 'r', encoding='utf-8') as f:
        sample = f.read(2048)
        f.seek(0)
        delim = ';' if ';' in sample else ','
        reader = csv.DictReader(f, delimiter=delim)
        for row in reader:
            for col_nome, col_valor in row.items():
                if 'chave' in col_nome.lower():
                    if col_valor.strip().strip("'\"") == chave:
                        itens_csv.append(row)
                        break # Já encontrou a linha desta chave, passa para a próxima linha do CSV
    return itens_csv

def comparar_e_exibir(chave: str, xml_data: dict, itens_csv: list[dict], nome_arquivo: str):
    print(f"\n{'='*80}")
    print(f"AUDITORIA ITEM A ITEM: {chave}")
    print(f"Arquivo XML: {nome_arquivo}")
    print(f"{'='*80}\n")
    
    print(f"📄 DADOS GERAIS DA NOTA (XML):")
    print(f"  Número: {xml_data.get('numero')} | Série: {xml_data.get('serie')} | Data: {xml_data.get('data_emissao', '')[:10]}")
    print(f"\n🔍 COMPARAÇÃO POR ITEM:")
    
    # Cria um dicionário do CSV indexado pelo número do item para fácil busca
    csv_por_item = {}
    for row in itens_csv:
        num_item = row.get('Número do Item : NF Item (Todos)', '').strip()
        if num_item:
            csv_por_item[num_item] = row

    # Compara cada item do XML com o CSV
    for item_xml in xml_data.get('itens', []):
        num_item = item_xml['numero_item']
        row_csv = csv_por_item.get(num_item)
        
        print(f"\n  📦 Item {num_item}:")
        print(f"    XML Desc : {item_xml['descricao'][:60]}")
        print(f"    XML NCM  : {item_xml['ncm']} | Valor: {item_xml['valor']}")
        
        if row_csv:
            desc_csv = row_csv.get('Descrição da Mercadoria/Serviço : NF Item (Todos)', '').strip()
            ncm_csv = row_csv.get('Código NCM : NF Item (Todos)', '').strip()
            
            match_desc = "✅" if item_xml['descricao'] == desc_csv else "❌ DIVERGENTE"
            match_ncm = "✅" if item_xml['ncm'] == ncm_csv else "❌ DIVERGENTE"
            
            print(f"    CSV Desc : {desc_csv[:60]} {match_desc}")
            print(f"    CSV NCM  : {ncm_csv} {match_ncm}")
        else:
            print(f"    ⚠️ Item {num_item} NÃO encontrado no CSV.")

    # Verifica se há itens no CSV que não estão no XML (ex: linha de resumo Item 0)
    print(f"\n  📋 ITENS APENAS NO CSV (ex: linhas de resumo):")
    encontrou_resumo = False
    for num_item, row in csv_por_item.items():
        if num_item not in [i['numero_item'] for i in xml_data.get('itens', [])]:
            desc_csv = row.get('Descrição da Mercadoria/Serviço : NF Item (Todos)', '').strip()
            ncm_csv = row.get('Código NCM : NF Item (Todos)', '').strip()
            valor_csv = row.get('Valor Total : NF (Todos) SOMA', '').strip()
            print(f"    Item {num_item}: Desc='{desc_csv}' | NCM='{ncm_csv}' | Valor Total='{valor_csv}'")
            encontrou_resumo = True
            
    if not encontrou_resumo:
        print("    (Nenhum)")

def main():
    if len(sys.argv) < 3:
        print("Uso: ./auditar_chave_v3.py <chave_44_digitos> <caminho_csv>")
        sys.exit(1)
    
    chave = sys.argv[1]
    csv_path = Path(sys.argv[2])
    
    dirs_zips = [Path.cwd() / 'DadosAdicionais-NFe', Path.cwd() / 'DadosAdicionais-CTe']
    
    print(f"🔎 Buscando documento PRINCIPAL para chave {chave}...")
    resultado = encontrar_xml_principal(chave, dirs_zips)
    
    if resultado is None:
        print(f"❌ Chave não encontrada em nenhum XML principal.")
        sys.exit(1)
    
    tipo_doc, nome_arquivo, xml_content = resultado
    
    if tipo_doc == 'NFe':
        xml_data = extrair_campos_nfe(xml_content)
        itens_csv = buscar_itens_no_csv(chave, csv_path)
        comparar_e_exibir(chave, xml_data, itens_csv, nome_arquivo)
    else:
        print(f"⚠️ Auditoria item a item implementada apenas para NFe por enquanto.")

if __name__ == '__main__':
    main()
