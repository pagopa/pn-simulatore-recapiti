import sys
from awsglue.transforms import *
from awsglue.utils import getResolvedOptions
from pyspark.context import SparkContext
from awsglue.context import GlueContext
from awsglue.job import Job

## @params: [JOB_NAME]
args = getResolvedOptions(sys.argv, ['JOB_NAME','mese_recupero_dati','secretsManager_SecretId','jdbc_connection','s3_bucket'])

sc = SparkContext()
glueContext = GlueContext(sc)
spark = glueContext.spark_session
job = Job(glueContext)
job.init(args['JOB_NAME'], args)


##################################
import boto3
import pyspark.sql.functions as F
import pyspark.sql.types as T
import json
from botocore.config import Config
import os
from datetime import datetime, date, timedelta
import urllib3
import io
import csv
import codecs

# recupero parametri d'ambiente del job
secretsManager_SecretId = args['secretsManager_SecretId']
jdbc_connection = args['jdbc_connection']
s3_bucket = args['s3_bucket']

# recupero credenziali db da secretsmanager
client = boto3.client("secretsmanager")
response = client.get_secret_value(SecretId=secretsManager_SecretId)
response_SecretString = json.loads(response['SecretString'])


def upload_chunk_su_s3(prefix_s3, key, index, header, chunk):
    """
    Carichiamo il chunk del csv dei residui su s3

    Args:
        prefix_s3 (string): prefisso del bucket fino alla cartella dove andremo a depositare la cartella che conterrà il csv dei residui
        key (string): nome del file csv originale dei residui
        index (int): indice incrementale per distinguere le partizioni
        header (string): intestazione del file csv
        chunk (list): lista di righe da inserire nel csv

    Returns:
        string: file_key del file caricato su s3
    """
    s3_file_key = f'{prefix_s3}/{key}_part_{index}.csv'
    # componiamo il file csv
    buffer = io.StringIO()
    writer = csv.writer(buffer, delimiter=';', quoting=csv.QUOTE_ALL)
    writer.writerow(header)
    writer.writerows(chunk)
    # carichiamo il csv su S3
    s3_client = boto3.client('s3')
    s3_client.put_object(
        Bucket=s3_bucket,
        Key=s3_file_key,
        Body=buffer.getvalue().encode('utf-8'), # codifica file csv
        ContentType='text/csv'
    )
    

def recupero_residui(deliveryDate,prefix_s3,mese_recupero_dati_string):
    """
    Funzione che recupera i residui attraverso la lambda 'GET_RESIDUAL_PAPERS', salva il/i csv dei residui su s3 (split se vi sono più di 10k righe) e ritorna la lista del/dei csv caricato/i su s3

    Args:
        deliveryDate (string): indica la settimana per il recupero dei residui, nel formato 'yyyy-MM-dd'
        prefix_s3 (string): prefisso del bucket fino alla cartella dove andremo a depositare la cartella che conterrà il csv dei residui
        mese_recupero_dati_string (string): data della prima settimana di simulazione, nel formato yyyy-MM-dd
    
    Returns:
        list: lista contenente un dizionario per ogni file csv dei residui che dovrà essere importato nella settimana target di simulazione
    """
    # inizializzazione urllib3
    http = urllib3.PoolManager()
    # chiamiamo la GET_RESIDUAL_PAPERS dando in input la deliveryDate
    config = Config(read_timeout=900) # allungato a 15 minuti
    lambda_delayer = boto3.client('lambda',config=config)
    payload_lambda={
        "operationType": "GET_RESIDUAL_PAPERS",
        "parameters": ["pn_delayer_paper_delivery_json_view", deliveryDate]
    }
    # gestione risposta GET_RESIDUAL_PAPERS
    response_lambda=lambda_delayer.invoke(FunctionName='pn-testDelayerLambda',Payload=json.dumps(payload_lambda))
    read_response = response_lambda['Payload'].read()
    string_response = read_response.decode('utf-8')
    response_dict = json.loads(string_response)
    if response_dict['statusCode'] != 200:
        raise Exception(f"Errore durante la GET_RESIDUAL_PAPERS: {response_dict}")
    downloadUrl = json.loads(response_dict['body'])['downloadUrl']
    key = json.loads(response_dict['body'])['key'].split('/')[-1][:-4]
    # download file dal presigned url
    response = http.request('GET', downloadUrl, preload_content=False)
    # check stato risposta
    if response.status != 200:
        raise Exception(f"Errore durante il download dei residui, statusCode: {response.status}")
    output_dict = {}
    # il numero massimo di righe per ogni file csv è 10000, ma per essere sicuri mettiamo impostiamo il numero massimo a 9900
    max_rows = 9900
    count_csv = 0
    # decodifica in streaming, senza portarsi tutto il file in memoria
    reader = csv.reader(codecs.iterdecode(response, 'utf-8'), delimiter=';')
    # controlliamo che il csv non sia vuoto
    try:
        # recuperiamo l'header
        header = next(reader)
    except StopIteration:
        # il csv è completamente vuoto ed è senza header
        header = None
    if header is not None:
        index = 0
        chunk = []
        list_rows = []
        for row in reader:
            # riempimento per creazione dataframe finale
            list_rows.append(row)
            # ad ogni iterazione prendiamo un chunk da 9900 righe e carichiamo il csv su s3
            chunk.append(row)
            if len(chunk) >= max_rows:
                upload_chunk_su_s3(prefix_s3, key, index, header, chunk)
                count_csv+=1
                chunk = []
                index += 1
        # ultimo chunk
        if chunk:
            upload_chunk_su_s3(prefix_s3, key, index, header, chunk)
            count_csv+=1                       
    # chiudiamo la connessione
    response.release_conn()
    # Creazione dataframe e output finale con dataframe e contatore
    df_residui = spark.createDataFrame(list_rows, schema=header)
    output_dict['contatore']=count_csv
    output_dict['dataframe']=df_residui

    return count_csv


def gestione_residui(mese_recupero_dati_string):
    """
    Funzione che gestisce la logica dei residui e ritorna la lista dei file da importare nella prima settimana di run

    Args:
        mese_recupero_dati_string (string): data della prima settimana di simulazione, nel formato yyyy-MM-dd
    
    Returns:
        list of dict: lista contenente un dizionario per ogni file csv dei residui che dovrà essere importato nella prima settimana di simulazione
    """
    mese_recupero_dati = date.fromisoformat(mese_recupero_dati_string)
    # controlliamo se vogliamo simulare il mese in cui ci troviamo, un mese passato o il mese successivo
    if (mese_recupero_dati.year,mese_recupero_dati.month) == (date_today.year,date_today.month):
        # SIMULAZIONE MESE CORRENTE
        if calcolo_numero_settimana_attuale_nel_mese(date_today) == 0:
            # caso in cui siamo nella prima settimana, quindi il mese inizia con lunedì oppure il mese inizia a cavallo con la fine del precedente
            delivery_date_residui = mese_recupero_dati - timedelta(days=7)
        else:
            # caso in cui siamo dalla seconda settimana in poi
            delivery_date_residui = mese_recupero_dati
        # se siamo al lunedì della settimana corrente devo considerare quella precedente perché pianificazione gira il lunedì
        if date_today==delivery_date_residui:
            delivery_date_residui = delivery_date_residui - timedelta(days=7)
    elif (mese_recupero_dati.year,mese_recupero_dati.month) > (date_today.year,date_today.month):
        # SIMULAZIONE MESE FUTURO CUT-OFF (ricorda: da requisito, recuperiamo i residui solo se simuliamo il mese successivo)
        if mese_recupero_dati.year == date_today.year and ((mese_recupero_dati.month - date_today.month) == 1):
            delivery_date_residui = date_today - timedelta(days=date_today.weekday())
            # se siamo al lunedì della settimana corrente devo considerare quella precedente perché pianificazione gira il lunedì
            if date_today==delivery_date_residui:
                delivery_date_residui = delivery_date_residui - timedelta(days=7)   
        else:
            delivery_date_residui = None
    else:
        # SIMULAZIONE MESE PASSATO
        delivery_date_residui = mese_recupero_dati
    # recuperiamo i residui per poi fare import data sulla prima settimana di simulazione
    if delivery_date_residui:
        print(f'La delivery date per il recupero dei residui è: {delivery_date_residui}')
        prefix_s3 = 'input/'+date_today[:4]+'/'+date_today[5:7]+'/'+date_today[8:10]+'/'+mese_recupero_dati_string[:7]+'/Residui/'+str(delivery_date_residui)
        numero_file_residui = recupero_residui(str(delivery_date_residui),prefix_s3,mese_recupero_dati_string)['contatore']
        if numero_file_residui != 0:
            print("Per questa simulazione ci sono residui!")
        else:
            print("Per questa simulazione non sono stati trovati residui da recuperare!")
    else:
        print("Per questa simulazione non verranno recuperati residui!")


# Mese recupero dati
mese_recupero_dati_string = args['mese_recupero_dati']
# Data corrente
date_today = date.today()

# calcoliamo il primo giorno del mese corrente
primo_del_mese = date_today.replace(day=1)
# calcoliamo giorno della settimana del primo del mese (RICORDA: con weekday(), 0=lunedì, 6=domenica)
offset = primo_del_mese.weekday()
# calcoliamo numero settimana nel mese
numero_settimana = (date_today.day + offset - 1) // 7



####### Procedimento di gestione dei residui
mese_recupero_dati = date.fromisoformat(mese_recupero_dati_string)
# controlliamo se vogliamo simulare il mese in cui ci troviamo, un mese passato o il mese successivo
if (mese_recupero_dati.year,mese_recupero_dati.month) == (date_today.year,date_today.month):
    # SIMULAZIONE MESE CORRENTE
    if numero_settimana == 0:
        # caso in cui siamo nella prima settimana, quindi il mese inizia con lunedì oppure il mese inizia a cavallo con la fine del precedente
        delivery_date_residui = mese_recupero_dati - timedelta(days=7)
    else:
        # caso in cui siamo dalla seconda settimana in poi
        delivery_date_residui = mese_recupero_dati
    # se siamo al lunedì della settimana corrente devo considerare quella precedente perché pianificazione gira il lunedì
    if date_today==delivery_date_residui:
        delivery_date_residui = delivery_date_residui - timedelta(days=7)
elif (mese_recupero_dati.year,mese_recupero_dati.month) > (date_today.year,date_today.month):
    # SIMULAZIONE MESE FUTURO CUT-OFF (ricorda: da requisito, recuperiamo i residui solo se simuliamo il mese successivo)
    if mese_recupero_dati.year == date_today.year and ((mese_recupero_dati.month - date_today.month) == 1):
        delivery_date_residui = date_today - timedelta(days=date_today.weekday())
        # se siamo al lunedì della settimana corrente devo considerare quella precedente perché pianificazione gira il lunedì
        if date_today==delivery_date_residui:
            delivery_date_residui = delivery_date_residui - timedelta(days=7)   
    else:
        delivery_date_residui = None
else:
    # SIMULAZIONE MESE PASSATO
    delivery_date_residui = mese_recupero_dati
# recuperiamo i residui per poi fare import data sulla prima settimana di simulazione
if delivery_date_residui:
    print(f'La delivery date per il recupero dei residui è: {delivery_date_residui}')
    
    print('Export in S3')
    # Recupero path di scrittura
    target_date = date.today()
    output_prefix = None
    # inizializzazione connessione verso s3
    s3_client = boto3.client('s3')
        
    for _ in range(120):  # limite di sicurezza a 120 gg
        input_prefix = target_date.strftime("%Y/%m/%d/")
        response = s3_client.list_objects_v2(
            Bucket=s3_bucket,
            Prefix='input/'+input_prefix+mese_recupero_dati_string[:7]+'/',
            MaxKeys=1
        )
        # se la cartella esiste, esco dal ciclo
        if 'Contents' in response:
            output_prefix = 'input/'+input_prefix+mese_recupero_dati_string[:7]+'/'
            break
        # altrimenti vado al giorno precedente
        target_date -= timedelta(days=1)
    
    if output_prefix == None:
        # se non viene trovata alcuna cartella corrispondente
        raise Exception("Nessuna folder input/yyyy/MM/dd_di_estrazione/yyyy_MM_simulazione su S3 creata negli ultimi 120 gg")

    prefix_s3 = output_prefix+'dati_extra/residui/'+str(delivery_date_residui)
    
    s3_resource = boto3.resource('s3')
    bucket = s3_resource.Bucket(s3_bucket) # eliminiamo eventuali residui esistenti
    bucket.objects.filter(Prefix=prefix_s3+'/').delete()
    
    
    df_residui_tot = recupero_residui(str(delivery_date_residui),prefix_s3,mese_recupero_dati_string)['dataframe']
    if df_residui_tot.count() > 0:
        print("Per questa delivery_date ci sono residui!")
        
        df_residui_tot.show()
        df_residui_tot_grouped = df_residui_tot.groupBy('productType','province')\
                                               .agg(F.count('requestId').alias('CONTEGGIO_REQUEST_ID'))\
                                               .withColumn('DELIVERY_DATE_RESIDUI',F.lit(delivery_date_residui))\
                                               .withColumn('MESE_SIMULAZIONE',F.lit(mese_recupero_dati))\
                                               .withColumnRenamed('productType','PRODUCT_TYPE')\
                                               .withColumnRenamed('province','PROVINCE')\
                                               .select('DELIVERY_DATE_RESIDUI','MESE_SIMULAZIONE','CONTEGGIO_REQUEST_ID','PRODUCT_TYPE','PROVINCE')
        df_residui_tot_grouped.show()
        
        print('Export su DB')      
        # Export su DB
        
        db_table='public."RESIDUI_PRODUZIONE_DELTA"'
        df_residui_tot_grouped.write \
                        .format("jdbc") \
                        .option("url", jdbc_connection) \
                        .option("dbtable", db_table) \
                        .option("user", response_SecretString['username']) \
                        .option("password", response_SecretString['password']) \
                        .option("driver", "org.postgresql.Driver") \
                        .mode("append") \
                        .save()

    else:
        print("Per questa delivery_date non sono stati trovati residui da recuperare!")
else:
    print("Per questa delivery_date non verranno recuperati residui!")


# da lasciare come ultimo comando per indicare che il job ha terminato con SUCCESS la sua esecuzione
job.commit()