import os
import warnings

import pandas as pd

from src.class_hst2txt import HST2TXT
from src.class_indusoftData import Indusoft_data
from src.funcoes import gerar_lista_datas

from entradas import export_path, hst_gerador, hst2txt_exe_path

warnings.filterwarnings('ignore')

print("############################################")
print("############ RELATORIO DIARIO ##############")
print("############################################")

#data_inicial = input("Entre a data de importação Inicial (Exemplo 01-01-2022): ")
data_inicial = '01-12-2023'
data_final = '04-12-2023'

data_inicial = '01-10-2026'
data_final = '26-10-2026'

print("############################################")
print("############ INICIA RELATORIO ##############")
print("############################################")

# Extract Data from Source
Gerador = HST2TXT(hst2txt_exe_path, hst_gerador, 'Gerador_work')

pasta1 = Gerador.load_hst_file_to_work(data_inicial, data_final)

if pasta1:
    print('Ok')
else:
    print('Erro Pasta Vasia')
    #sys.exit()

Gerador.extract_hst_file_to_txt()
# Export path location to work with data
work_path = Gerador.work_path_location()
generator_path = Gerador.new_data_path()


Dados_Gerador = Indusoft_data(work_path, generator_path)
Dados_Gerador.set_labels(["K2Q1_PA","K3Q1_PA","K4Q1_PA","K5Q1_PA","K6Q1_PA","K7Q1_PA","K8Q1_PA","K9Q1_PA"])

lista_data = gerar_lista_datas(data_inicial, data_final)

frames_15min = []
for data_importacao in lista_data:
    if not Dados_Gerador.verifica_arquivos(data_importacao):
        continue

    df_15min = Dados_Gerador.get_dataframe_by_interval(
        data_importacao,
        Dados_Gerador.labels,
        interval_minutes=15,
        transpose_data=False,
    )

    if df_15min.empty:
        continue

    df_15min = df_15min.reset_index()
    df_15min.columns = ['DATA_HORA', *Dados_Gerador.labels]
    df_15min['DATA'] = df_15min['DATA_HORA'].dt.strftime('%d-%m-%Y')
    frames_15min.append(df_15min[['DATA', *Dados_Gerador.labels]])

if not frames_15min:
    print('Nenhum dado encontrado para o período informado.')
    Gerador.remove_work()
    raise SystemExit

relatorio = pd.concat(frames_15min, ignore_index=True)
relatorio = relatorio.groupby('DATA', as_index=False)[Dados_Gerador.labels].max()

# Export to CSV

campos = [
    'DATA', 'Turbogerador (kva)', 'Concessionaria (kva)',
    'Caldeira (kva)', 'ETE (kva)', 'Fermentacao (kva)',
    'Secador (kva)', 'Destilaria (kva)', 'Industria (kva)'
]
relatorio.columns = ['DATA', *campos[1:]]
os.makedirs(export_path, exist_ok=True)
relatorio.to_csv(
    os.path.join(export_path, 'demandas_do_dia.csv'),
    sep='\t',
    index=False,
    decimal=','
)

print("############################################")
print("############ RELATORIO PRONTO ##############")
print("############################################")

Gerador.remove_work()