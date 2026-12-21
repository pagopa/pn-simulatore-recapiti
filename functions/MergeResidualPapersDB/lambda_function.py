"""
AWS Lambda che si occupa di effettuare l'operazione di MERGE fra le tabelle del db denominate "RESIDUI_PRODUZIONE_DELTA" e "RESIDUI_PRODUZIONE"

Trigger:
    Step function pn-simulatore-recapiti-sf-RecuperoDati-Weekly --> DA MODIFICARE

Input:
    mese_recupero_dati: mese per il recupero dati, nel formato yyyy-MM-dd
"""
import json
import boto3
import pg8000
import os

def recupero_credenziali_db(secretsManager_SecretId):
    """
    Recupera le credenziali di connessione al db salvate sul secret manager

    Args:
        secretsManager_SecretId (string): arn dell'istanza secret manager che contiene le credenziali del db

    Returns:
        dict: credenziali del db recuperate dal secret manager
    """
    client = boto3.client("secretsmanager")
    response = client.get_secret_value(SecretId=secretsManager_SecretId)
    response_SecretString = json.loads(response['SecretString'])
    return response_SecretString


def connessione_db(db_host, db_name, db_port, creds):
    """
    Crea la connessione al db

    Args:
        db_host (string): server del db
        db_name (string): nome del db
        db_port (string): porta del db
        creds (string): contiene le credenziali del db recuperate dal secret manager

    Returns:
        pg8000.legacy.Connection: istanza di connessione al db
    """
    conn = pg8000.connect(
        host=db_host,
        database=db_name,
        user=creds["username"],
        password=creds["password"],
        port=db_port
    )
    return conn


def lambda_handler(event, context):
    # recupero mese_recupero_dati dai parametri di input
    mese_recupero_dati = event['mese_recupero_dati']
    # recupero variabili d'ambiente
    secretsManager_SecretId = os.environ['secretsManager_SecretId']
    db_host = os.environ['DB_HOST']
    db_name = os.environ['DB_NAME']
    db_port = os.environ['DB_PORT']
    # recupero credenziali da SecretsManager
    creds = recupero_credenziali_db(secretsManager_SecretId)
    # connessione db
    conn = connessione_db(db_host, db_name, db_port, creds)
    # query
    cur = conn.cursor()    
    cur.execute('SELECT COUNT(*) FROM public."RESIDUI_PRODUZIONE_DELTA"')
    count_rows_delta_table = int(cur.fetchone()[0])
    if count_rows_delta_table == 0:
        raise Exception(f"Errore: tabella RESIDUI_PRODUZIONE vuota per il mese di {mese_recupero_dati[:-3]}")
    cur.execute(
        '''
            MERGE INTO public."RESIDUI_PRODUZIONE"
            USING public."RESIDUI_PRODUZIONE_DELTA"
            ON (public."RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE" = public."RESIDUI_PRODUZIONE_DELTA"."MESE_SIMULAZIONE"
                AND public."RESIDUI_PRODUZIONE"."PROVINCE" = public."RESIDUI_PRODUZIONE_DELTA"."PROVINCE"
                AND public."RESIDUI_PRODUZIONE"."PRODUCT_TYPE" = public."RESIDUI_PRODUZIONE_DELTA"."PRODUCT_TYPE") 
            --When records are matched, update the records if there is any change
            WHEN MATCHED AND public."RESIDUI_PRODUZIONE"."CONTEGGIO_REQUEST_ID" <> public."RESIDUI_PRODUZIONE_DELTA"."CONTEGGIO_REQUEST_ID" 
            AND public."RESIDUI_PRODUZIONE"."DELIVERY_DATE_RESIDUI" >= public."RESIDUI_PRODUZIONE_DELTA"."DELIVERY_DATE_RESIDUI" 
            THEN UPDATE SET 
            "MESE_SIMULAZIONE" = public."RESIDUI_PRODUZIONE_DELTA"."MESE_SIMULAZIONE", 
            "PROVINCE" = public."RESIDUI_PRODUZIONE_DELTA"."PROVINCE",
            "PRODUCT_TYPE" = public."RESIDUI_PRODUZIONE_DELTA"."PRODUCT_TYPE", 
            "DELIVERY_DATE_RESIDUI" = public."RESIDUI_PRODUZIONE_DELTA"."DELIVERY_DATE_RESIDUI", 
            "CONTEGGIO_REQUEST_ID" = public."RESIDUI_PRODUZIONE_DELTA"."CONTEGGIO_REQUEST_ID"
            WHEN NOT MATCHED 
            THEN INSERT ("MESE_SIMULAZIONE", "PROVINCE", "PRODUCT_TYPE", "DELIVERY_DATE_RESIDUI", 
            "CONTEGGIO_REQUEST_ID") 
            VALUES 
            (public."RESIDUI_PRODUZIONE_DELTA"."MESE_SIMULAZIONE",public."RESIDUI_PRODUZIONE_DELTA"."PROVINCE",
            public."RESIDUI_PRODUZIONE_DELTA"."PRODUCT_TYPE", public."RESIDUI_PRODUZIONE_DELTA"."DELIVERY_DATE_RESIDUI", 
            public."RESIDUI_PRODUZIONE_DELTA"."CONTEGGIO_REQUEST_ID");
        '''
    )
    conn.commit()
    cur.close()
    conn.close()

    return {'statusCode': 200}
 