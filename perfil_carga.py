"""Exporta os nove medidores HST para Excel, sem modificar os originais."""
import argparse
from pathlib import Path
import shutil
import subprocess
import tempfile
import pandas as pd

BASE = Path(__file__).resolve().parent
TAGS_PA = [f"K{i}Q1.PA" for i in range(1, 10)]
TAGS_PAP = [f"K{i}Q1.PAP" for i in range(1, 10)]
TAGS = TAGS_PA + TAGS_PAP
NOMES = ["Gerador diesel", "Turbogerador", "Energisa", "Caldeira",
         "ETE", "Fermentacao e torre", "Secador", "Destilaria", "Industria"]

def extrair(arquivo, exe, pasta):
    copia = pasta / arquivo.name
    shutil.copy2(arquivo, copia)
    subprocess.run([str(exe), str(copia)], cwd=pasta, check=True,
                   capture_output=True, timeout=180)
    saidas = {p.suffix.lower(): p for p in pasta.iterdir()
              if p.stem.lower() == copia.stem.lower()}
    hdr, txt = saidas[".hdr"], saidas[".txt"]
    cab = pd.read_csv(hdr, names=["tag"], encoding="latin1")["tag"]
    tags = cab.iloc[1:].str.strip().str.replace("_", ".", regex=False).tolist()
    # Leitura posicional: somente data, hora e as dezoito potencias.
    pos = {tag: i + 2 for i, tag in enumerate(tags)}
    cols = [0, 1] + [pos[t] for t in TAGS if t in pos]
    df = pd.read_csv(txt, sep="\t", header=None, usecols=sorted(cols),
                     encoding="latin1", dtype=str)
    ts = pd.to_datetime(df[0], format="%d/%m/%Y", errors="coerce")
    ts += pd.to_timedelta(df[1], errors="coerce")
    out = pd.DataFrame(index=pd.DatetimeIndex(ts, name="Data_Hora"))
    for tag in TAGS:
        out[tag] = (pd.to_numeric(df[pos[tag]].str.replace(",", ".", regex=False),
                                  errors="coerce").to_numpy()
                    if tag in pos else float("nan"))
    out = out.loc[out.index.notna()]
    if out.empty or not out.notna().any().any():
        raise ValueError("Nenhuma amostra valida dos medidores")
    return out, [t for t in TAGS if t not in pos]

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--hst", type=Path, default=BASE.parent / "HST")
    ap.add_argument("--exe", type=Path, default=BASE / "HST2TXT.exe")
    ap.add_argument("--saida", type=Path)
    ap.add_argument("--intervalo", type=int, default=15, choices=[1,5,15,30,60])
    a = ap.parse_args()
    raiz, exe = a.hst.resolve(), a.exe.resolve()
    saida = (a.saida or raiz / "perfil_carga.xlsx").resolve()
    if not raiz.is_dir():
        ap.error(f"Pasta inexistente: {raiz}")
    if not exe.is_file():
        ap.error(f"Conversor inexistente: {exe}. Informe --exe.")
    arquivos = sorted(p for p in raiz.rglob("*")
                      if p.is_file() and p.suffix.lower() == ".hst")
    if not arquivos:
        ap.error("Nenhum HST encontrado")
    quadros, log = [], []
    for i, arquivo in enumerate(arquivos, 1):
        print(f"[{i}/{len(arquivos)}] {arquivo}")
        try:
            with tempfile.TemporaryDirectory(prefix="perfil_hst_") as temp:
                df, faltantes = extrair(arquivo, exe, Path(temp))
            quadros.append(df)
            log.append([str(arquivo.relative_to(raiz)), "OK", len(df),
                        ", ".join(faltantes), str(df.index.min()), str(df.index.max())])
        except Exception as e:
            log.append([str(arquivo.relative_to(raiz)), "ERRO", 0, str(e), "", ""])
            print(f"  ERRO: {e}")
    auditoria = pd.DataFrame(log, columns=["Arquivo", "Status", "Amostras",
                             "Observacao", "Inicio", "Fim"])
    if not quadros:
        auditoria.to_csv(saida.with_suffix(".erros.csv"), index=False)
        raise SystemExit("Nenhum arquivo convertido; consulte o CSV de erros.")
    bruto = pd.concat(quadros).sort_index()
    # Amostras duplicadas: combinar valores validos sem somar medidores.
    duplicatas = int(bruto.index.duplicated().sum())
    bruto = bruto.groupby(level=0).last()
    regra = f"{a.intervalo}min"
    perfil = bruto.resample(regra).mean()
    contagem = bruto.resample(regra).count()
    saida.parent.mkdir(parents=True, exist_ok=True)
    metadados = pd.DataFrame({"TAG": TAGS, "Medidor": NOMES * 2,
                              "Grandeza": ["Potencia ativa"] * 9 + ["Potencia aparente"] * 9,
                              "Unidade esperada": ["kW"] * 9 + ["kVA"] * 9,
                              "Validacao": ["Confirmar escala no supervisorio"] * 18})
    info = pd.DataFrame({"Parametro": ["Intervalo (min)", "Arquivos encontrados",
                          "Arquivos com erro", "Timestamps duplicados",
                          "Metodo", "Fuso horario"],
                         "Valor": [a.intervalo, len(arquivos),
                          int((auditoria.Status == "ERRO").sum()), duplicatas,
                          "Media aritmetica das amostras validas; sem interpolacao",
                          "Original do HST; sem ajuste automatico"]})
    with pd.ExcelWriter(saida, engine="openpyxl",
                        datetime_format="dd/mm/yyyy hh:mm:ss") as writer:
        for nome, tabela in [("Perfil_Ativa", perfil[TAGS_PA]),
                             ("Perfil_Aparente", perfil[TAGS_PAP]),
                             ("Amostras_Ativa", contagem[TAGS_PA]),
                             ("Amostras_Aparente", contagem[TAGS_PAP])]:
            for k, inicio in enumerate(range(0, len(tabela), 1000000), 1):
                aba = nome if k == 1 else f"{nome}_{k}"
                tabela.iloc[inicio:inicio+1000000].to_excel(writer, sheet_name=aba)
        auditoria.to_excel(writer, sheet_name="Arquivos", index=False)
        metadados.to_excel(writer, sheet_name="Medidores", index=False)
        info.to_excel(writer, sheet_name="Configuracao", index=False)
        for ws in writer.sheets.values():
            ws.freeze_panes = "B2"
            ws.auto_filter.ref = ws.dimensions
            ws.column_dimensions["A"].width = 30
            for col in "BCDEFGHIJ":
                ws.column_dimensions[col].width = 19
            if ws.title.startswith("Perfil"):
                for row in ws.iter_rows(min_row=2, min_col=2):
                    for cell in row:
                        cell.number_format = "0.00"
    print(f"Excel gerado: {saida}")
    print(f"Arquivos com erro: {(auditoria.Status == 'ERRO').sum()}")

if __name__ == "__main__":
    main()
