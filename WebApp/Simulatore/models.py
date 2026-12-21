from django.db import models
from django_pgviews import view as pg

# necessario per impostare sul db il tipo timestamp without time zone per DatetimeField
class NaiveDateTimeField(models.DateTimeField):
    def db_type(self, connection):
        return 'timestamp without time zone'


class table_simulazione(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    NOME = models.CharField(max_length=50, null=True)
    DESCRIZIONE = models.TextField(null=True)
    STATO = models.CharField(max_length=20, null=True) # [Lavorata, In lavorazione, Schedulata, Fallita, Bozza]
    TRIGGER = models.CharField(max_length=10, null=True) # [Schedule, Now]
    START_TIMESTAMP = NaiveDateTimeField(null=True) # formato yyyy-MM-dd HH:mm:ss
    END_TIMESTAMP = NaiveDateTimeField(null=True) # formato yyyy-MM-dd HH:mm:ss
    MESE_SIMULAZIONE = models.CharField(max_length=20, null=True)# formato yyyy-MM
    TIPO_CAPACITA = models.CharField(max_length=25, null=True)  # [BAU, Picco, Combinata, Produzione] -> Per le automatizzate settiamo "Produzione"
    TIPO_SIMULAZIONE = models.CharField(max_length=25, null=True) # [Manuale, Automatizzata]
    PIANIFICAZIONE_POSTALIZZAZIONI = models.CharField(max_length=60, null=True) # ['Utilizza le commesse di default', 'Utilizza le commesse di default e le commesse di mock', 'Utilizza solo le commesse di mock']
    POSTALIZZAZIONI_FUORI_COMMESSA = models.BooleanField(null=True) # flag "Aggiungi postalizzazioni fuori commessa" selezionabile nello STEP 2 
    FLAG_RESIDUI = models.BooleanField(null=True) # flag selezionabile nello STEP 1 che consente all'utente di decidere se recuperare o meno i residui durante la simulazione
    class Meta:
        db_table = 'SIMULAZIONE'
        indexes = [
            models.Index(fields=['MESE_SIMULAZIONE'], name='indice_mese_simulazione'),
            models.Index(fields=['START_TIMESTAMP'], name='indice_start_timestamp'),
        ]

class table_capacita_simulate(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    CAPACITY = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE = models.IntegerField(null=True)
    SUM_WEEKLY_ESTIMATE = models.IntegerField(null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    COD_SIGLA_PROVINCIA = models.CharField(max_length=5, null=True)
    PRODUCT_890 = models.BooleanField(null=True)
    PRODUCT_AR = models.BooleanField(null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    FLAG_DEFAULT = models.BooleanField(null=True)
    SIMULAZIONE_ID = models.ForeignKey(table_simulazione, db_column='SIMULAZIONE_ID', on_delete=models.CASCADE, null=True)
    class Meta:
        db_table = 'CAPACITA_SIMULATE'
        indexes = [
            models.Index(fields=['SIMULAZIONE_ID'], name='indice_simulazione_id'),
            models.Index(fields=['ACTIVATION_DATE_FROM'], name='indice_activation_date_from'),
            models.Index(fields=['ACTIVATION_DATE_TO'], name='indice_activation_date_to'),
            models.Index(fields=['COD_SIGLA_PROVINCIA'], name='indice_cod_sigla_provincia'),
            models.Index(fields=['CAPACITY'], name='indice_capacity'),
            models.Index(fields=['LAST_UPDATE_TIMESTAMP'], name='indice_last_update_timestamp_3')
        ]
    '''
    FLAG_DEFAULT: serve per tracciare le modifiche dell'utente alle capacità reali tramite la WebApp
    Regole FLAG_DEFAULT:
        - per tipo capacità bau, settiamo FLAG_DEFAULT a False solo per recapitista-provincia-settimana in cui l'utente modifica la capacità
        - per tipo capacità picco, settiamo FLAG_DEFAULT a False
        - per tipo capacità combinata, settiamo FLAG_DEFAULT a False solo per recapitista-provincia-settimana in cui l'utente modifica la capacità
        - per le capacità con ACTIVATION_DATE_TO NULL, settiamo False solo per tipo capacità picco
        - altrimenti True
    '''
    
class table_capacita_simulate_delta(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    CAPACITY = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE = models.IntegerField(null=True)
    SUM_WEEKLY_ESTIMATE = models.IntegerField(null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    COD_SIGLA_PROVINCIA = models.CharField(max_length=5, null=True)
    PRODUCT_890 = models.BooleanField(null=True)
    PRODUCT_AR = models.BooleanField(null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    FLAG_DEFAULT = models.BooleanField(null=True)
    SIMULAZIONE_ID = models.IntegerField(null=True)
    class Meta:
        db_table = 'CAPACITA_SIMULATE_DELTA'


class table_declared_capacity(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    CAPACITY = models.IntegerField(null=True)
    GEOKEY = models.CharField(max_length=5, null=True)
    TENDER_ID_GEOKEY = models.CharField(max_length=11, null=True)
    PRODUCT_890 = models.BooleanField(null=True)
    PRODUCT_AR = models.BooleanField(null=True)
    PRODUCT_RS = models.BooleanField(null=True)
    TENDER_ID = models.CharField(max_length=8, null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    CREATED_AT = NaiveDateTimeField(null=True)
    PEAK_CAPACITY = models.IntegerField(null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    PK = models.CharField(max_length=100, null=True)
    PRODUCTION_CAPACITY = models.IntegerField(null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    class Meta:
        db_table = 'DECLARED_CAPACITY'
        indexes = [
            models.Index(fields=['GEOKEY'], name='indice_geokey'),
            models.Index(fields=['ACTIVATION_DATE_FROM'], name='indice_activation_date_from_2'),
            models.Index(fields=['ACTIVATION_DATE_TO'], name='indice_activation_date_to_2'),
            models.Index(fields=['PK'], name='indice_pk'),
            models.Index(fields=['LAST_UPDATE_TIMESTAMP'], name='indice_last_update_timestamp'),
        ]

class table_declared_capacity_delta(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    CAPACITY = models.IntegerField(null=True)
    GEOKEY = models.CharField(max_length=5, null=True)
    TENDER_ID_GEOKEY = models.CharField(max_length=11, null=True)
    PRODUCT_890 = models.BooleanField(null=True)
    PRODUCT_AR = models.BooleanField(null=True)
    PRODUCT_RS = models.BooleanField(null=True)
    TENDER_ID = models.CharField(max_length=8, null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    CREATED_AT = NaiveDateTimeField(null=True)
    PEAK_CAPACITY = models.IntegerField(null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    PK = models.CharField(max_length=100, null=True)
    PRODUCTION_CAPACITY = models.IntegerField(null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    class Meta:
        db_table = 'DECLARED_CAPACITY_DELTA'

class table_sender_limit(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    PK = models.CharField(max_length=80, null=True)
    DELIVERY_DATE = models.DateField(null=True)
    WEEKLY_ESTIMATE = models.IntegerField(null=True)
    MONTHLY_ESTIMATE = models.IntegerField(null=True)
    ORIGINAL_ESTIMATE = models.IntegerField(null=True)
    PA_ID = models.CharField(max_length=80, null=True)
    PRODUCT_TYPE = models.CharField(max_length=3, null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    class Meta:
        db_table = 'SENDER_LIMIT'
        indexes = [
            models.Index(fields=['DELIVERY_DATE'], name='indice_delivery_date'),
            models.Index(fields=['PROVINCE'], name='indice_province'),
            models.Index(fields=['PK'], name='indice_pk_2'),
            models.Index(fields=['LAST_UPDATE_TIMESTAMP'], name='indice_last_update_timestamp_2')
        ]

class table_sender_limit_delta(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    PK = models.CharField(max_length=80, null=True)
    DELIVERY_DATE = models.DateField(null=True)
    WEEKLY_ESTIMATE = models.IntegerField(null=True)
    MONTHLY_ESTIMATE = models.IntegerField(null=True)
    ORIGINAL_ESTIMATE = models.IntegerField(null=True)
    PA_ID = models.CharField(max_length=80, null=True)
    PRODUCT_TYPE = models.CharField(max_length=3, null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    class Meta:
        db_table = 'SENDER_LIMIT_DELTA'

class table_cap_prov_reg(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    CAP = models.CharField(max_length=5, null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    PROVINCIA = models.CharField(max_length=50, null=True)
    COD_SIGLA_PROVINCIA = models.CharField(max_length=5, null=True)
    POP_CAP = models.IntegerField(null=True)
    PERCENTUALE_POP_CAP = models.DecimalField(max_digits=11, decimal_places=9, null=True)
    class Meta:
        db_table = 'CAP_PROV_REG'
        indexes = [
            models.Index(fields=['PROVINCIA'], name='indice_provincia'),
            models.Index(fields=['COD_SIGLA_PROVINCIA'], name='indice_cod_sigla_provincia_2')
        ]

class table_output_grafico_ente(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    SIMULAZIONE_ID = models.ForeignKey(table_simulazione, db_column='SIMULAZIONE_ID', on_delete=models.CASCADE, null=True)
    SENDER_PA_ID = models.CharField(max_length=80, null=True)
    SETTIMANA_DELIVERY = NaiveDateTimeField(null=True)
    COUNT_REQUEST = models.IntegerField(null=True)
    class Meta:
        db_table = 'OUTPUT_GRAFICO_ENTE'
        indexes = [
            models.Index(fields=['SIMULAZIONE_ID'], name='indice_simulazione_id_2'),
            models.Index(fields=['SENDER_PA_ID'], name='indice_sender_pa_id'),
            models.Index(fields=['SETTIMANA_DELIVERY'], name='indice_settimana_delivery_2')
        ]

class table_output_grafico_reg_recap(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    SIMULAZIONE_ID = models.ForeignKey(table_simulazione, db_column='SIMULAZIONE_ID', on_delete=models.CASCADE, null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    SETTIMANA_DELIVERY = NaiveDateTimeField(null=True)
    PROVINCIA_RECAPITISTA = models.CharField(max_length=100, null=True)
    COUNT_REQUEST = models.IntegerField(null=True)
    class Meta:
        db_table = 'OUTPUT_GRAFICO_REG_RECAP'
        indexes = [
            models.Index(fields=['SIMULAZIONE_ID'], name='indice_simulazione_id_3'),
            models.Index(fields=['PROVINCE'], name='indice_province_2'),
            models.Index(fields=['SETTIMANA_DELIVERY'], name='indice_settimana_delivery'),
            models.Index(fields=['COUNT_REQUEST'], name='indice_count_request')
        ]

class table_output_residui_ente(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    SIMULAZIONE_ID = models.ForeignKey(table_simulazione, db_column='SIMULAZIONE_ID', on_delete=models.CASCADE, null=True)
    SENDER_PA_ID = models.CharField(max_length=80, null=True)
    COUNT_RESIDUI = models.IntegerField(null=True)
    class Meta:
        db_table = 'OUTPUT_RESIDUI_ENTE'
        indexes = [
            models.Index(fields=['SIMULAZIONE_ID'], name='indice_simulazione_id_5'),
            models.Index(fields=['SENDER_PA_ID'], name='indice_sender_pa_id_2'),
        ]

class table_output_residui_reg_recap(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    SIMULAZIONE_ID = models.ForeignKey(table_simulazione, db_column='SIMULAZIONE_ID', on_delete=models.CASCADE, null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    PROVINCIA_RECAPITISTA = models.CharField(max_length=100, null=True)
    COUNT_RESIDUI = models.IntegerField(null=True)
    class Meta:
        db_table = 'OUTPUT_RESIDUI_REG_RECAP'
        indexes = [
            models.Index(fields=['SIMULAZIONE_ID'], name='indice_simulazione_id_6'),
            models.Index(fields=['PROVINCE'], name='indice_province_3'),
        ]


class table_capacita_simulate_cap(models.Model):
    ID = models.AutoField(primary_key=True, unique=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    CAPACITY = models.IntegerField(null=True)
    PEAK_CAPACITY = models.IntegerField(null=True)
    GEOKEY = models.CharField(max_length=5, null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    SIMULAZIONE_ID = models.ForeignKey(table_simulazione, db_column='SIMULAZIONE_ID', on_delete=models.CASCADE, null=True)
    class Meta:
        db_table = 'CAPACITA_SIMULATE_CAP'
        indexes = [
            models.Index(fields=['SIMULAZIONE_ID'], name='indice_simulazione_id_4')
        ]


class table_sender_limit_mock(models.Model):
    ID = models.AutoField(primary_key=True)
    SIMULAZIONE_ID = models.ForeignKey(table_simulazione, db_column='SIMULAZIONE_ID', on_delete=models.CASCADE, null=True)
    DELIVERY_DATE = models.CharField(null=True) # formato yyyy-MM
    PA_ID = models.CharField(max_length=80, null=True)
    MONTHLY_ESTIMATE = models.IntegerField(null=True)
    PRODUCT_TYPE = models.CharField(max_length=80, null=True)
    SUDDIVISIONE_GEOGRAFICA = models.CharField(max_length=80, null=True)
    LAST_UPDATE_TIMESTAMP = NaiveDateTimeField(null=True)
    class Meta:
        db_table = 'SENDER_LIMIT_MOCK'
        indexes = [
            models.Index(fields=['SIMULAZIONE_ID'], name='indice_simulazione_id_7'),
            models.Index(fields=['DELIVERY_DATE'], name='indice_delivery_date_2'),
            models.Index(fields=['SUDDIVISIONE_GEOGRAFICA'], name='indice_suddivisione_geografica'),
            models.Index(fields=['LAST_UPDATE_TIMESTAMP'], name='indice_last_update_timestamp_5')
        ]


class table_residui_produzione(models.Model):
    ID = models.AutoField(primary_key=True)
    DELIVERY_DATE_RESIDUI = models.DateField(null=True)
    MESE_SIMULAZIONE = models.DateField(null=True)
    CONTEGGIO_REQUEST_ID = models.IntegerField(null=True)
    PRODUCT_TYPE = models.CharField(max_length=3, null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    class Meta:
        db_table = 'RESIDUI_PRODUZIONE'
        indexes = [
            models.Index(fields=['DELIVERY_DATE_RESIDUI'], name='indice_delivery_date_residui'),
            models.Index(fields=['MESE_SIMULAZIONE'], name='indice_mese_simulazione_2'),
            models.Index(fields=['PROVINCE'], name='indice_province_4'),
        ]


class table_residui_produzione_delta(models.Model):
    ID = models.AutoField(primary_key=True)
    DELIVERY_DATE_RESIDUI = models.DateField(null=True)
    MESE_SIMULAZIONE = models.DateField(null=True)
    CONTEGGIO_REQUEST_ID = models.IntegerField(null=True)
    PRODUCT_TYPE = models.CharField(max_length=3, null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    class Meta:
        db_table = 'RESIDUI_PRODUZIONE_DELTA'
        indexes = [
            models.Index(fields=['DELIVERY_DATE_RESIDUI'], name='indice_delivery_date_residui_2'),
            models.Index(fields=['MESE_SIMULAZIONE'], name='indice_mese_simulazione_3'),
            models.Index(fields=['PROVINCE'], name='indice_province_5'),
        ]
        

# VISTA view_output_capacity_setting_mock
class view_output_capacity_setting_mock(pg.View):
    id = models.AutoField(primary_key=True)
    SIMULAZIONE_ID = models.IntegerField(null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    CAPACITY = models.IntegerField(null=True)
    PEAK_CAPACITY = models.IntegerField(null=True)
    PRODUCTION_CAPACITY = models.IntegerField(null=True)
    SUM_WEEKLY_ESTIMATE_DEFAULT = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE_DEFAULT = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE_MOCK = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA = models.IntegerField(null=True)
    COUNT_RESIDUI = models.IntegerField(null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    PROVINCIA = models.CharField(max_length=50, null=True)
    COD_SIGLA_PROVINCIA = models.CharField(max_length=5, null=True)
    PRODUCT_890 = models.BooleanField(null=True)
    PRODUCT_AR = models.BooleanField(null=True)
    MONTH_DELIVERY = models.SmallIntegerField(null=True)

    sql = """
        WITH "MOCK_PROV" AS (
        SELECT "SENDER_LIMIT_MOCK"."SIMULAZIONE_ID", "SENDER_LIMIT_MOCK"."DELIVERY_DATE","SENDER_LIMIT_MOCK"."PRODUCT_TYPE", "SENDER_LIMIT_MOCK"."PA_ID","COD_SIGLA_PROVINCIA", "SENDER_LIMIT_MOCK"."MONTHLY_ESTIMATE"
        FROM public."SENDER_LIMIT_MOCK" 
        INNER JOIN (SELECT DISTINCT "PROVINCIA", "COD_SIGLA_PROVINCIA" FROM public."CAP_PROV_REG") AS "PROV"
            ON "PROV"."COD_SIGLA_PROVINCIA" = public."SENDER_LIMIT_MOCK"."SUDDIVISIONE_GEOGRAFICA"
        WHERE "SUDDIVISIONE_GEOGRAFICA" IN (
        SELECT DISTINCT "COD_SIGLA_PROVINCIA" 
        FROM public."CAP_PROV_REG"
        )
        ),
        "MOCK_REG" AS (
        SELECT * 
        FROM public."SENDER_LIMIT_MOCK" 
        WHERE "SUDDIVISIONE_GEOGRAFICA" IN (
        SELECT DISTINCT "REGIONE" 
        FROM public."CAP_PROV_REG"
        )
        ),
        "MOCK_ITA" AS (
        SELECT * 
        FROM public."SENDER_LIMIT_MOCK" 
        WHERE "SUDDIVISIONE_GEOGRAFICA" ='Italia'
        ),
        "PROV_POP" AS (
        SELECT "REGIONE", "COD_SIGLA_PROVINCIA",
        SUM("POP_CAP") AS "POP_PROV" 
        FROM public."CAP_PROV_REG" 
        GROUP BY ("REGIONE","COD_SIGLA_PROVINCIA")
        ),
        "REG_POP" AS (
        SELECT "REGIONE",
        SUM("POP_CAP") AS "POP_REG" 
        FROM public."CAP_PROV_REG" 
        GROUP BY ("REGIONE")
        )
        ,
        "PERC_REG_POP" AS (
        SELECT 'Italia' AS "SUDDIVISIONE_GEOGRAFICA", "REG_POP"."REGIONE",
        "POP_REG"/(SELECT SUM("POP_CAP")FROM public."CAP_PROV_REG" )::NUMERIC AS "PERC_POP_REG" 
        FROM "REG_POP" 
        )
        ,
        "PERC_REG_PROV_POP" AS (
        SELECT "PROV_POP"."REGIONE", "COD_SIGLA_PROVINCIA",
        "POP_PROV"/"POP_REG"::NUMERIC AS "PERC_POP_PROV" 
        FROM "PROV_POP" 
        LEFT JOIN "REG_POP" 
        ON "PROV_POP"."REGIONE" = "REG_POP"."REGIONE"
        ),
        "MONTHLY_MOCK_REG" AS (
        SELECT "SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE","PA_ID",
            "PERC_REG_PROV_POP"."COD_SIGLA_PROVINCIA",
            ROUND("MONTHLY_ESTIMATE" * "PERC_POP_PROV") AS "MONTHLY_ESTIMATE"
        FROM "MOCK_REG"
        LEFT JOIN "PERC_REG_PROV_POP"
        ON "PERC_REG_PROV_POP"."REGIONE" = "MOCK_REG"."SUDDIVISIONE_GEOGRAFICA"
        ),
        "MONTHLY_MOCK_ITA" AS (
        SELECT "SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE","PA_ID",
            "PERC_REG_POP"."REGIONE",
            ROUND("MONTHLY_ESTIMATE" * "PERC_POP_REG") AS "MONTHLY_ESTIMATE"
        FROM "MOCK_ITA"
        LEFT JOIN "PERC_REG_POP"
        ON "PERC_REG_POP"."SUDDIVISIONE_GEOGRAFICA" = "MOCK_ITA"."SUDDIVISIONE_GEOGRAFICA"
        ),
        "MONTHLY_MOCK_ITA_PROV" AS (
        SELECT "SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE","PA_ID",
            "PERC_REG_PROV_POP"."COD_SIGLA_PROVINCIA",
            ROUND("MONTHLY_ESTIMATE" * "PERC_POP_PROV") AS "MONTHLY_ESTIMATE"
        FROM "MONTHLY_MOCK_ITA"
        LEFT JOIN "PERC_REG_PROV_POP"
        ON "PERC_REG_PROV_POP"."REGIONE" = "MONTHLY_MOCK_ITA"."REGIONE"
        ),
        "UNION_ALL" AS (
        SELECT * 
        FROM "MOCK_PROV"
        UNION 
        SELECT * 
        FROM "MONTHLY_MOCK_REG"
        UNION 
        SELECT * 
        FROM "MONTHLY_MOCK_ITA_PROV"
        ),
        "UNION_ALL_FLAG_FUORI_COMMESSA" AS (
        SELECT *, CASE WHEN "PA_ID" = 'FUORI_COMMESSA' THEN 1 ELSE 0 END AS "FLAG_FUORI_COMMESSA" 
        FROM "UNION_ALL"
        ),
        "SUM_MOCK_BY_MONTH" AS (
        SELECT "SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE", 
            "COD_SIGLA_PROVINCIA", SUM("MONTHLY_ESTIMATE") AS "SUM_MONTHLY_ESTIMATE_MOCK"
        FROM "UNION_ALL_FLAG_FUORI_COMMESSA"
        GROUP BY ("SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE","COD_SIGLA_PROVINCIA","FLAG_FUORI_COMMESSA")
        HAVING "FLAG_FUORI_COMMESSA" = 0
        ),
        "SUM_FUORI_COMMESSA_BY_MONTH" AS (
        SELECT "SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE", 
            "COD_SIGLA_PROVINCIA", SUM("MONTHLY_ESTIMATE") AS "SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA"
        FROM "UNION_ALL_FLAG_FUORI_COMMESSA"
        GROUP BY ("SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE","COD_SIGLA_PROVINCIA","FLAG_FUORI_COMMESSA")
        HAVING "FLAG_FUORI_COMMESSA" = 1
        ),
        "SENDERLIMIT_MOCK_BY_MONTH" AS (
        SELECT "SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE","COD_SIGLA_PROVINCIA"
        FROM "UNION_ALL"
        GROUP BY ("SIMULAZIONE_ID", "DELIVERY_DATE", "PRODUCT_TYPE","COD_SIGLA_PROVINCIA")
        ),
        "SUM_SENDERLIMIT_MOCK_BY_MONTH" AS (
        SELECT "SENDERLIMIT_MOCK_BY_MONTH"."SIMULAZIONE_ID",
        "SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE", "SENDERLIMIT_MOCK_BY_MONTH"."PRODUCT_TYPE",
        "SENDERLIMIT_MOCK_BY_MONTH"."COD_SIGLA_PROVINCIA",
        "SUM_MOCK_BY_MONTH"."SUM_MONTHLY_ESTIMATE_MOCK", "SUM_FUORI_COMMESSA_BY_MONTH"."SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA"
        FROM "SENDERLIMIT_MOCK_BY_MONTH"
        LEFT JOIN "SUM_MOCK_BY_MONTH"
        ON "SENDERLIMIT_MOCK_BY_MONTH"."SIMULAZIONE_ID" = "SUM_MOCK_BY_MONTH"."SIMULAZIONE_ID"
        AND "SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE" = "SUM_MOCK_BY_MONTH"."DELIVERY_DATE"
        AND "SENDERLIMIT_MOCK_BY_MONTH"."PRODUCT_TYPE" = "SUM_MOCK_BY_MONTH"."PRODUCT_TYPE"
        AND "SENDERLIMIT_MOCK_BY_MONTH"."COD_SIGLA_PROVINCIA" = "SUM_MOCK_BY_MONTH"."COD_SIGLA_PROVINCIA"
        LEFT JOIN "SUM_FUORI_COMMESSA_BY_MONTH"
        ON "SENDERLIMIT_MOCK_BY_MONTH"."SIMULAZIONE_ID" = "SUM_FUORI_COMMESSA_BY_MONTH"."SIMULAZIONE_ID"
        AND "SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE" = "SUM_FUORI_COMMESSA_BY_MONTH"."DELIVERY_DATE"
        AND "SENDERLIMIT_MOCK_BY_MONTH"."PRODUCT_TYPE" = "SUM_FUORI_COMMESSA_BY_MONTH"."PRODUCT_TYPE"
        AND "SENDERLIMIT_MOCK_BY_MONTH"."COD_SIGLA_PROVINCIA" = "SUM_FUORI_COMMESSA_BY_MONTH"."COD_SIGLA_PROVINCIA"
        ),
        "SENDERLIMIT_BY_MONTH" AS (
        SELECT DISTINCT ON ("PA_ID","PRODUCT_TYPE", "DELIVERY_DATE","PROVINCE")
        "DELIVERY_DATE","WEEKLY_ESTIMATE", "MONTHLY_ESTIMATE", "PA_ID", "PRODUCT_TYPE", "PROVINCE"
        FROM public."SENDER_LIMIT"
        ),
        "SUM_SENDERLIMIT_BY_MONTH" AS (
        SELECT "DELIVERY_DATE", "PRODUCT_TYPE", "PROVINCE", SUM("WEEKLY_ESTIMATE") AS "SUM_WEEKLY_ESTIMATE", SUM("MONTHLY_ESTIMATE") AS "SUM_MONTHLY_ESTIMATE"
        FROM "SENDERLIMIT_BY_MONTH"
        GROUP BY "DELIVERY_DATE", "PRODUCT_TYPE", "PROVINCE"
        )
        ,
        "PROV_REG" AS (
        SELECT DISTINCT ON ("COD_SIGLA_PROVINCIA") "PROVINCIA","REGIONE","COD_SIGLA_PROVINCIA"
        FROM public."CAP_PROV_REG"
        ),
        "FILTERED_CAPACITY_BY_PRODUCT" AS (
        SELECT
        public."DECLARED_CAPACITY"."UNIFIED_DELIVERY_DRIVER",
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM",
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_TO",
        public."DECLARED_CAPACITY"."CAPACITY",
        public."DECLARED_CAPACITY"."PEAK_CAPACITY",
        public."DECLARED_CAPACITY"."PRODUCTION_CAPACITY",
        "SUM_SENDERLIMIT_BY_MONTH"."SUM_WEEKLY_ESTIMATE",
        "SUM_SENDERLIMIT_BY_MONTH"."SUM_MONTHLY_ESTIMATE",
        "PROV_REG"."REGIONE",
        "PROV_REG"."COD_SIGLA_PROVINCIA",
        "PROV_REG"."PROVINCIA",
        "SUM_SENDERLIMIT_BY_MONTH"."PRODUCT_TYPE",
        public."DECLARED_CAPACITY"."PRODUCT_890",
        public."DECLARED_CAPACITY"."PRODUCT_AR",
        EXTRACT(MONTH FROM "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE") AS "MONTH_DELIVERY"
        FROM public."DECLARED_CAPACITY"
        LEFT JOIN "PROV_REG"
        ON "PROV_REG"."COD_SIGLA_PROVINCIA" = public."DECLARED_CAPACITY"."GEOKEY"
        INNER JOIN "SUM_SENDERLIMIT_BY_MONTH"
        ON "PROV_REG"."COD_SIGLA_PROVINCIA" = "SUM_SENDERLIMIT_BY_MONTH"."PROVINCE"
        AND (
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM" >= 
        ("SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE" + ((1 - EXTRACT(DOW FROM  "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE")::int + 7) % 7) * INTERVAL '1 day')
        AND 
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM" <= 
        (("SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE" + INTERVAL '1 month') + ((1 - EXTRACT(DOW FROM "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE" + INTERVAL '1 month')::int + 7) % 7) * INTERVAL '1 day')
        )
            AND (("SUM_SENDERLIMIT_BY_MONTH"."PRODUCT_TYPE"='890' AND public."DECLARED_CAPACITY"."PRODUCT_890"=true)
            OR ("SUM_SENDERLIMIT_BY_MONTH"."PRODUCT_TYPE"='AR' AND public."DECLARED_CAPACITY"."PRODUCT_AR"=true))
        ),
        "FILTERED_CAPACITY_BY_PRODUCT_AND_RESIDUI" AS (
        SELECT 
            "FILTERED_CAPACITY_BY_PRODUCT"."UNIFIED_DELIVERY_DRIVER",
        "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_FROM",
        "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_TO",
        "FILTERED_CAPACITY_BY_PRODUCT"."CAPACITY",
        "FILTERED_CAPACITY_BY_PRODUCT"."PEAK_CAPACITY",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCTION_CAPACITY",
        "FILTERED_CAPACITY_BY_PRODUCT"."SUM_WEEKLY_ESTIMATE",
        "FILTERED_CAPACITY_BY_PRODUCT"."SUM_MONTHLY_ESTIMATE",
        "FILTERED_CAPACITY_BY_PRODUCT"."REGIONE",
        "FILTERED_CAPACITY_BY_PRODUCT"."COD_SIGLA_PROVINCIA",
        "FILTERED_CAPACITY_BY_PRODUCT"."PROVINCIA",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_TYPE",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_890",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_AR",
        "FILTERED_CAPACITY_BY_PRODUCT"."MONTH_DELIVERY",
        public."RESIDUI_PRODUZIONE"."CONTEGGIO_REQUEST_ID" AS "COUNT_RESIDUI"
        FROM "FILTERED_CAPACITY_BY_PRODUCT"
        LEFT JOIN "RESIDUI_PRODUZIONE"
        ON "FILTERED_CAPACITY_BY_PRODUCT"."COD_SIGLA_PROVINCIA" = "RESIDUI_PRODUZIONE"."PROVINCE"
        AND "RESIDUI_PRODUZIONE"."PRODUCT_TYPE"="FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_TYPE"
        AND (
                "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_FROM" >= 
                ("RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE" + ((1 - EXTRACT(DOW FROM  "RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE")::int + 7) % 7) * INTERVAL '1 day')
                AND 
                "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_FROM" <= 
                (("RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE" + INTERVAL '1 month') + ((1 - EXTRACT(DOW FROM "RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE" + INTERVAL '1 month')::int + 7) % 7) * INTERVAL '1 day')
                ) AND
                EXTRACT(MONTH FROM "RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE") = "FILTERED_CAPACITY_BY_PRODUCT"."MONTH_DELIVERY"
        ),
        "FILTERED_CAPACITY_BY_PRODUCT_MOCK" AS (
        SELECT
        public."DECLARED_CAPACITY"."UNIFIED_DELIVERY_DRIVER",
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM",
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_TO",
        public."DECLARED_CAPACITY"."CAPACITY",
        public."DECLARED_CAPACITY"."PEAK_CAPACITY",
        public."DECLARED_CAPACITY"."PRODUCTION_CAPACITY",
        "SUM_SENDERLIMIT_MOCK_BY_MONTH"."SUM_MONTHLY_ESTIMATE_MOCK" AS "SUM_MONTHLY_ESTIMATE_MOCK",
        "SUM_SENDERLIMIT_MOCK_BY_MONTH"."SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA" AS "SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA",
        "SUM_SENDERLIMIT_MOCK_BY_MONTH"."SIMULAZIONE_ID",
        "PROV_REG"."REGIONE",
        "PROV_REG"."COD_SIGLA_PROVINCIA",
        "PROV_REG"."PROVINCIA",
        "SUM_SENDERLIMIT_MOCK_BY_MONTH"."PRODUCT_TYPE",
        public."DECLARED_CAPACITY"."PRODUCT_890",
        public."DECLARED_CAPACITY"."PRODUCT_AR",
        EXTRACT(MONTH FROM TO_DATE(CONCAT("SUM_SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD')) AS "MONTH_DELIVERY"
        FROM public."DECLARED_CAPACITY"
        LEFT JOIN "PROV_REG"
        ON "PROV_REG"."COD_SIGLA_PROVINCIA" = public."DECLARED_CAPACITY"."GEOKEY"
        INNER JOIN "SUM_SENDERLIMIT_MOCK_BY_MONTH"
        ON "PROV_REG"."COD_SIGLA_PROVINCIA" = "SUM_SENDERLIMIT_MOCK_BY_MONTH"."COD_SIGLA_PROVINCIA"
        WHERE (
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM" >= 
        (TO_DATE(CONCAT("SUM_SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD') + 
            ((1 - EXTRACT(DOW FROM  TO_DATE(CONCAT("SUM_SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD'))::int + 7) % 7) 
            * INTERVAL '1 day')
        AND 
        public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM" <= 
        ((TO_DATE(CONCAT("SUM_SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD') + INTERVAL '1 month') + 
        ((1 - EXTRACT(DOW FROM TO_DATE(CONCAT("SUM_SENDERLIMIT_MOCK_BY_MONTH"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD')+ INTERVAL '1 month')::int + 7) % 7) * INTERVAL '1 day')
        )
            AND (("SUM_SENDERLIMIT_MOCK_BY_MONTH"."PRODUCT_TYPE"='890' AND public."DECLARED_CAPACITY"."PRODUCT_890"=true)
            OR ("SUM_SENDERLIMIT_MOCK_BY_MONTH"."PRODUCT_TYPE"='AR' AND public."DECLARED_CAPACITY"."PRODUCT_AR"=true))
        ),
        "SIMULAZIONI_MOCK" AS (
        SELECT DISTINCT public."SENDER_LIMIT_MOCK"."SIMULAZIONE_ID", public."SENDER_LIMIT_MOCK"."DELIVERY_DATE", public."SIMULAZIONE"."FLAG_RESIDUI",
        public."SIMULAZIONE"."PIANIFICAZIONE_POSTALIZZAZIONI"
                FROM public."SENDER_LIMIT_MOCK"
                LEFT JOIN public."SIMULAZIONE"
                ON public."SENDER_LIMIT_MOCK"."SIMULAZIONE_ID" = public."SIMULAZIONE"."ID"
                ),
                "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE" AS (
                SELECT * 
                FROM "FILTERED_CAPACITY_BY_PRODUCT_AND_RESIDUI"
                INNER JOIN "SIMULAZIONI_MOCK"
                ON "FILTERED_CAPACITY_BY_PRODUCT_AND_RESIDUI"."ACTIVATION_DATE_FROM" >= 
                    (TO_DATE(CONCAT("SIMULAZIONI_MOCK"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD') + 
                    ((1 - EXTRACT(DOW FROM TO_DATE(CONCAT("SIMULAZIONI_MOCK"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD'))::int + 7) % 7) 
                    * INTERVAL '1 day')
                    AND 
                    "FILTERED_CAPACITY_BY_PRODUCT_AND_RESIDUI"."ACTIVATION_DATE_FROM" <= 
                    ((TO_DATE(CONCAT("SIMULAZIONI_MOCK"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD') + INTERVAL '1 month') + ((1 - EXTRACT(DOW FROM TO_DATE(CONCAT("SIMULAZIONI_MOCK"."DELIVERY_DATE", '-01'), 'YYYY-MM-DD') + INTERVAL '1 month')::int + 7) % 7) * INTERVAL '1 day')
                ),
                "JOINED_FILTERED_CAPACITY_BY_PRODUCT_AND_MOCK" AS (
                SELECT "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE".*,
        CASE WHEN "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."PIANIFICAZIONE_POSTALIZZAZIONI" = 'Utilizza solo le commesse di mock' 
        THEN 0
        ELSE "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."SUM_MONTHLY_ESTIMATE"
        END AS "SUM_MONTHLY_ESTIMATE_DEFAULT",
        CASE WHEN "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."FLAG_RESIDUI" = TRUE 
            THEN "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."COUNT_RESIDUI" 
            ELSE 0
        END AS "SUM_COUNT_RESIDUI",
            "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."SUM_MONTHLY_ESTIMATE_MOCK",
            "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA"
        FROM "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"
        LEFT JOIN "FILTERED_CAPACITY_BY_PRODUCT_MOCK"
        ON "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."UNIFIED_DELIVERY_DRIVER" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."UNIFIED_DELIVERY_DRIVER" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."ACTIVATION_DATE_FROM" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."ACTIVATION_DATE_FROM" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."ACTIVATION_DATE_TO" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."ACTIVATION_DATE_TO"
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."CAPACITY" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."CAPACITY" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."PEAK_CAPACITY" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."PEAK_CAPACITY" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."PRODUCTION_CAPACITY" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."PRODUCTION_CAPACITY"
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."REGIONE" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."REGIONE" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."COD_SIGLA_PROVINCIA" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."COD_SIGLA_PROVINCIA" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."PROVINCIA" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."PROVINCIA"
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."PRODUCT_TYPE" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."PRODUCT_TYPE"
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."PRODUCT_890" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."PRODUCT_890" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."PRODUCT_AR" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."PRODUCT_AR" 
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."MONTH_DELIVERY" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."MONTH_DELIVERY"
        AND "FILTERED_CAPACITY_BY_PRODUCT_AND_SIMULAZIONE"."SIMULAZIONE_ID" = "FILTERED_CAPACITY_BY_PRODUCT_MOCK"."SIMULAZIONE_ID"
        )
        SELECT
        ROW_NUMBER() OVER () AS id,  
        "UNIFIED_DELIVERY_DRIVER",
        "SIMULAZIONE_ID",
        "ACTIVATION_DATE_FROM",
        "ACTIVATION_DATE_TO",
        "CAPACITY",
        "PEAK_CAPACITY",
        "PRODUCTION_CAPACITY",
        SUM("SUM_WEEKLY_ESTIMATE") AS "SUM_WEEKLY_ESTIMATE_DEFAULT",
        SUM("SUM_MONTHLY_ESTIMATE_DEFAULT") AS "SUM_MONTHLY_ESTIMATE_DEFAULT",
        SUM("SUM_MONTHLY_ESTIMATE_MOCK") AS "SUM_MONTHLY_ESTIMATE_MOCK",
        SUM("SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA") AS "SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA",
        SUM("SUM_COUNT_RESIDUI") AS "COUNT_RESIDUI",
        "REGIONE",
        "PROVINCIA",
        "COD_SIGLA_PROVINCIA",
        "PRODUCT_890",
        "PRODUCT_AR",
        "MONTH_DELIVERY"
        FROM "JOINED_FILTERED_CAPACITY_BY_PRODUCT_AND_MOCK"
        GROUP BY "UNIFIED_DELIVERY_DRIVER","SIMULAZIONE_ID","COD_SIGLA_PROVINCIA","MONTH_DELIVERY","ACTIVATION_DATE_FROM","ACTIVATION_DATE_TO","CAPACITY","PEAK_CAPACITY","PRODUCTION_CAPACITY","REGIONE","PROVINCIA","PRODUCT_890","PRODUCT_AR"
        """
    
    class Meta:
        db_table = 'output_capacity_setting_mock'
        managed = False


# VISTA output_capacity_setting
class view_output_capacity_setting(pg.View):
    id = models.AutoField(primary_key=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    CAPACITY = models.IntegerField(null=True)
    PEAK_CAPACITY = models.IntegerField(null=True)
    PRODUCTION_CAPACITY = models.IntegerField(null=True)
    SUM_WEEKLY_ESTIMATE_DEFAULT = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE_DEFAULT = models.IntegerField(null=True)
    COUNT_RESIDUI = models.IntegerField(null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    COD_SIGLA_PROVINCIA = models.CharField(max_length=5, null=True)
    PROVINCIA = models.CharField(max_length=50, null=True)
    PRODUCT_890 = models.BooleanField(null=True)
    PRODUCT_AR = models.BooleanField(null=True)
    MONTH_DELIVERY = models.SmallIntegerField(null=True)

    sql = """
    WITH "SENDERLIMIT_BY_MONTH" AS (
        SELECT DISTINCT ON ("PA_ID","PRODUCT_TYPE", "DELIVERY_DATE","PROVINCE")
            "DELIVERY_DATE","WEEKLY_ESTIMATE", "MONTHLY_ESTIMATE", "PA_ID", "PRODUCT_TYPE", "PROVINCE"
        FROM public."SENDER_LIMIT"
    ),
    "SUM_SENDERLIMIT_BY_MONTH" AS (
        SELECT "DELIVERY_DATE", "PRODUCT_TYPE", "PROVINCE", SUM("WEEKLY_ESTIMATE") AS "SUM_WEEKLY_ESTIMATE", SUM("MONTHLY_ESTIMATE") AS "SUM_MONTHLY_ESTIMATE"
        FROM "SENDERLIMIT_BY_MONTH"
        GROUP BY "DELIVERY_DATE", "PRODUCT_TYPE", "PROVINCE"
    ),
    "PROV_REG" AS (
        SELECT DISTINCT ON ("COD_SIGLA_PROVINCIA") "PROVINCIA","REGIONE","COD_SIGLA_PROVINCIA"
        FROM public."CAP_PROV_REG"
    ),
    "FILTERED_CAPACITY_BY_PRODUCT" AS (
        SELECT
            public."DECLARED_CAPACITY"."UNIFIED_DELIVERY_DRIVER",
            public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM",
            public."DECLARED_CAPACITY"."ACTIVATION_DATE_TO",
            public."DECLARED_CAPACITY"."CAPACITY",
            public."DECLARED_CAPACITY"."PEAK_CAPACITY",
            public."DECLARED_CAPACITY"."PRODUCTION_CAPACITY",
            "SUM_SENDERLIMIT_BY_MONTH"."SUM_WEEKLY_ESTIMATE",
            "SUM_SENDERLIMIT_BY_MONTH"."SUM_MONTHLY_ESTIMATE",
            "PROV_REG"."REGIONE",
            "PROV_REG"."COD_SIGLA_PROVINCIA",
            "PROV_REG"."PROVINCIA",
            "SUM_SENDERLIMIT_BY_MONTH"."PRODUCT_TYPE",
            public."DECLARED_CAPACITY"."PRODUCT_890",
            public."DECLARED_CAPACITY"."PRODUCT_AR",
            EXTRACT(MONTH FROM "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE") AS "MONTH_DELIVERY",
        "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE",
        ((1 - EXTRACT(DOW FROM  "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE")::int + 7) % 7) * INTERVAL '1 day'
                FROM public."DECLARED_CAPACITY"
                LEFT JOIN "PROV_REG"
                    ON "PROV_REG"."COD_SIGLA_PROVINCIA" = public."DECLARED_CAPACITY"."GEOKEY"
                INNER JOIN "SUM_SENDERLIMIT_BY_MONTH"
                    ON "PROV_REG"."COD_SIGLA_PROVINCIA" = "SUM_SENDERLIMIT_BY_MONTH"."PROVINCE"
                    AND (
            public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM" >= 
            ("SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE" + ((1 - EXTRACT(DOW FROM  "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE")::int + 7) % 7) * INTERVAL '1 day')
            AND 
            public."DECLARED_CAPACITY"."ACTIVATION_DATE_FROM" <= 
            (("SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE" + INTERVAL '1 month') + ((1 - EXTRACT(DOW FROM "SUM_SENDERLIMIT_BY_MONTH"."DELIVERY_DATE" + INTERVAL '1 month')::int + 7) % 7) * INTERVAL '1 day')
            )
                WHERE ("SUM_SENDERLIMIT_BY_MONTH"."PRODUCT_TYPE"='890' AND public."DECLARED_CAPACITY"."PRODUCT_890"=true)
                    OR ("SUM_SENDERLIMIT_BY_MONTH"."PRODUCT_TYPE"='AR' AND public."DECLARED_CAPACITY"."PRODUCT_AR"=true)
    ),
    "FILTERED_CAPACITY_JOIN_RESIDUI" AS (
        SELECT 
            "FILTERED_CAPACITY_BY_PRODUCT"."UNIFIED_DELIVERY_DRIVER",
        "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_FROM",
        "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_TO",
        "FILTERED_CAPACITY_BY_PRODUCT"."CAPACITY",
        "FILTERED_CAPACITY_BY_PRODUCT"."PEAK_CAPACITY",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCTION_CAPACITY",
        "FILTERED_CAPACITY_BY_PRODUCT"."SUM_WEEKLY_ESTIMATE",
        "FILTERED_CAPACITY_BY_PRODUCT"."SUM_MONTHLY_ESTIMATE",
        "FILTERED_CAPACITY_BY_PRODUCT"."REGIONE",
        "FILTERED_CAPACITY_BY_PRODUCT"."COD_SIGLA_PROVINCIA",
        "FILTERED_CAPACITY_BY_PRODUCT"."PROVINCIA",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_TYPE",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_890",
        "FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_AR",
        "FILTERED_CAPACITY_BY_PRODUCT"."MONTH_DELIVERY",
        public."RESIDUI_PRODUZIONE"."CONTEGGIO_REQUEST_ID" AS "COUNT_RESIDUI"
        FROM "FILTERED_CAPACITY_BY_PRODUCT"
        LEFT JOIN "RESIDUI_PRODUZIONE"
        ON "FILTERED_CAPACITY_BY_PRODUCT"."COD_SIGLA_PROVINCIA" = "RESIDUI_PRODUZIONE"."PROVINCE"
        AND "RESIDUI_PRODUZIONE"."PRODUCT_TYPE"="FILTERED_CAPACITY_BY_PRODUCT"."PRODUCT_TYPE"
        AND (
                "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_FROM" >= 
                ("RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE" + ((1 - EXTRACT(DOW FROM  "RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE")::int + 7) % 7) * INTERVAL '1 day')
                AND 
                "FILTERED_CAPACITY_BY_PRODUCT"."ACTIVATION_DATE_FROM" <= 
                (("RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE" + INTERVAL '1 month') + ((1 - EXTRACT(DOW FROM "RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE" + INTERVAL '1 month')::int + 7) % 7) * INTERVAL '1 day')
                ) AND
                EXTRACT(MONTH FROM "RESIDUI_PRODUZIONE"."MESE_SIMULAZIONE") = "FILTERED_CAPACITY_BY_PRODUCT"."MONTH_DELIVERY"
    )
    SELECT
        ROW_NUMBER() OVER () AS id,  
        "UNIFIED_DELIVERY_DRIVER",
        "ACTIVATION_DATE_FROM",
        "ACTIVATION_DATE_TO",
        "CAPACITY",
        "PEAK_CAPACITY",
        "PRODUCTION_CAPACITY",
        SUM("SUM_WEEKLY_ESTIMATE") AS "SUM_WEEKLY_ESTIMATE_DEFAULT",
        SUM("SUM_MONTHLY_ESTIMATE") AS "SUM_MONTHLY_ESTIMATE_DEFAULT",
        MAX("COUNT_RESIDUI") AS "COUNT_RESIDUI",
        "REGIONE",
        "PROVINCIA",
        "COD_SIGLA_PROVINCIA",
        "PRODUCT_890",
        "PRODUCT_AR",
        "MONTH_DELIVERY"
        FROM "FILTERED_CAPACITY_JOIN_RESIDUI"
        GROUP BY "UNIFIED_DELIVERY_DRIVER","COD_SIGLA_PROVINCIA","MONTH_DELIVERY","ACTIVATION_DATE_FROM","ACTIVATION_DATE_TO","CAPACITY","PEAK_CAPACITY","PRODUCTION_CAPACITY","REGIONE","PROVINCIA","PRODUCT_890","PRODUCT_AR"
    """

    class Meta:
        db_table = 'output_capacity_setting'
        managed = False



# VISTA output_modified_capacity_setting
class view_output_modified_capacity_setting(pg.View):
    id = models.AutoField(primary_key=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    ACTIVATION_DATE_FROM = NaiveDateTimeField(null=True)
    ACTIVATION_DATE_TO = NaiveDateTimeField(null=True)
    CAPACITY = models.IntegerField(null=True) # contiene la capacità reale di bau
    MODIFIED_CAPACITY = models.IntegerField(null=True) # contiene la capacità specificata dall'utente tramite il modulo della Nuova simulazione
    PEAK_CAPACITY = models.IntegerField(null=True) # contiene la capacità reale di picco
    PRODUCTION_CAPACITY = models.IntegerField(null=True)
    SUM_WEEKLY_ESTIMATE = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE_DEFAULT = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE_MOCK = models.IntegerField(null=True)
    SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA = models.IntegerField(null=True)
    COUNT_RESIDUI = models.IntegerField(null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    COD_SIGLA_PROVINCIA = models.CharField(max_length=5, null=True)
    PROVINCIA = models.CharField(max_length=50, null=True)
    PRODUCT_890 = models.BooleanField(null=True)
    PRODUCT_AR = models.BooleanField(null=True)
    MONTH_DELIVERY = models.SmallIntegerField(null=True)
    SIMULAZIONE_ID = models.IntegerField(null=True)

    sql = """
        WITH "OUTPUT_DEFAULT" AS (
        SELECT
        ROW_NUMBER() OVER () AS id,
        public."CAPACITA_SIMULATE"."UNIFIED_DELIVERY_DRIVER",         
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting"."ACTIVATION_DATE_FROM"::date THEN public."output_capacity_setting"."ACTIVATION_DATE_FROM"
        ELSE public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"
        END AS "ACTIVATION_DATE_FROM",
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_TO"::date = public."output_capacity_setting"."ACTIVATION_DATE_TO"::date THEN public."output_capacity_setting"."ACTIVATION_DATE_TO"
        ELSE public."CAPACITA_SIMULATE"."ACTIVATION_DATE_TO"
        END AS "ACTIVATION_DATE_TO",
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting"."ACTIVATION_DATE_FROM"::date THEN public."output_capacity_setting"."CAPACITY"
        ELSE 0
        END AS "CAPACITY",
        public."CAPACITA_SIMULATE"."CAPACITY" AS "MODIFIED_CAPACITY",
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting"."ACTIVATION_DATE_FROM"::date THEN public."CAPACITA_SIMULATE"."SUM_WEEKLY_ESTIMATE"
        ELSE 0
        END AS "SUM_WEEKLY_ESTIMATE",
        COALESCE(public."output_capacity_setting"."SUM_MONTHLY_ESTIMATE_DEFAULT", 0) AS "SUM_MONTHLY_ESTIMATE_DEFAULT",
        0 AS "SUM_MONTHLY_ESTIMATE_MOCK",
        0 AS "SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA",
        COALESCE(public."output_capacity_setting"."COUNT_RESIDUI", 0) AS "COUNT_RESIDUI",
        public."CAPACITA_SIMULATE"."REGIONE", 
        public."CAPACITA_SIMULATE"."COD_SIGLA_PROVINCIA",
        public."output_capacity_setting"."PROVINCIA",
        public."output_capacity_setting"."PRODUCTION_CAPACITY",
        public."output_capacity_setting"."PEAK_CAPACITY",
        public."CAPACITA_SIMULATE"."PRODUCT_890",
        public."CAPACITA_SIMULATE"."PRODUCT_AR",
        public."output_capacity_setting"."MONTH_DELIVERY",
        public."CAPACITA_SIMULATE"."SIMULAZIONE_ID"
        FROM public."CAPACITA_SIMULATE"
        LEFT JOIN public."SIMULAZIONE"
        ON public."CAPACITA_SIMULATE"."SIMULAZIONE_ID" = public."SIMULAZIONE"."ID"
        LEFT JOIN public."output_capacity_setting"
        ON public."CAPACITA_SIMULATE"."UNIFIED_DELIVERY_DRIVER" = public."output_capacity_setting"."UNIFIED_DELIVERY_DRIVER"
        AND public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting"."ACTIVATION_DATE_FROM"::date
        AND public."CAPACITA_SIMULATE"."COD_SIGLA_PROVINCIA" = public."output_capacity_setting"."COD_SIGLA_PROVINCIA"
        AND public."CAPACITA_SIMULATE"."PRODUCT_890" = public."output_capacity_setting"."PRODUCT_890"
        AND public."CAPACITA_SIMULATE"."PRODUCT_AR" = public."output_capacity_setting"."PRODUCT_AR"
        AND public."CAPACITA_SIMULATE"."SUM_MONTHLY_ESTIMATE" = (public."output_capacity_setting"."SUM_MONTHLY_ESTIMATE_DEFAULT" + COALESCE(public."output_capacity_setting"."COUNT_RESIDUI", 0) )
        AND EXTRACT(MONTH FROM CAST(CONCAT("MESE_SIMULAZIONE",'-01') AS DATE)) = public."output_capacity_setting"."MONTH_DELIVERY"
        WHERE (
            public."SIMULAZIONE"."PIANIFICAZIONE_POSTALIZZAZIONI" = 'Utilizza le commesse di default' 
            AND public."SIMULAZIONE"."POSTALIZZAZIONI_FUORI_COMMESSA" = FALSE
        )
        ),
        "OUTPUT_MOCK" AS (
        SELECT
        ROW_NUMBER() OVER () AS id,
        public."CAPACITA_SIMULATE"."UNIFIED_DELIVERY_DRIVER",         
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting_mock"."ACTIVATION_DATE_FROM"::date THEN public."output_capacity_setting_mock"."ACTIVATION_DATE_FROM"
        ELSE public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"
        END AS "ACTIVATION_DATE_FROM",
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_TO"::date = public."output_capacity_setting_mock"."ACTIVATION_DATE_TO"::date THEN public."output_capacity_setting_mock"."ACTIVATION_DATE_TO"
        ELSE public."CAPACITA_SIMULATE"."ACTIVATION_DATE_TO"
        END AS "ACTIVATION_DATE_TO",
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting_mock"."ACTIVATION_DATE_FROM"::date THEN public."output_capacity_setting_mock"."CAPACITY"
        ELSE 0
        END AS "CAPACITY",
        public."CAPACITA_SIMULATE"."CAPACITY" AS "MODIFIED_CAPACITY",
        CASE 
        WHEN public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting_mock"."ACTIVATION_DATE_FROM"::date THEN public."CAPACITA_SIMULATE"."SUM_WEEKLY_ESTIMATE"
        ELSE 0
        END AS "SUM_WEEKLY_ESTIMATE",
        COALESCE(public."output_capacity_setting_mock"."SUM_MONTHLY_ESTIMATE_DEFAULT", 0) AS "SUM_MONTHLY_ESTIMATE_DEFAULT",
        COALESCE(public."output_capacity_setting_mock"."SUM_MONTHLY_ESTIMATE_MOCK", 0) AS "SUM_MONTHLY_ESTIMATE_MOCK",
        COALESCE(public."output_capacity_setting_mock"."SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA", 0) AS "SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA",
        COALESCE(public."output_capacity_setting_mock"."COUNT_RESIDUI", 0) AS "COUNT_RESIDUI",
        public."CAPACITA_SIMULATE"."REGIONE", 
        public."CAPACITA_SIMULATE"."COD_SIGLA_PROVINCIA",
        public."output_capacity_setting_mock"."PROVINCIA",
        public."output_capacity_setting_mock"."PRODUCTION_CAPACITY",
        public."output_capacity_setting_mock"."PEAK_CAPACITY",
        public."CAPACITA_SIMULATE"."PRODUCT_890",
        public."CAPACITA_SIMULATE"."PRODUCT_AR",
        public."output_capacity_setting_mock"."MONTH_DELIVERY",
        public."CAPACITA_SIMULATE"."SIMULAZIONE_ID"
        FROM public."CAPACITA_SIMULATE"
        LEFT JOIN public."SIMULAZIONE"
        ON public."CAPACITA_SIMULATE"."SIMULAZIONE_ID" = public."SIMULAZIONE"."ID"
        LEFT JOIN public."output_capacity_setting_mock"
        ON public."CAPACITA_SIMULATE"."UNIFIED_DELIVERY_DRIVER" = public."output_capacity_setting_mock"."UNIFIED_DELIVERY_DRIVER"
        AND public."CAPACITA_SIMULATE"."SIMULAZIONE_ID" = public."output_capacity_setting_mock"."SIMULAZIONE_ID"
        AND public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"::date = public."output_capacity_setting_mock"."ACTIVATION_DATE_FROM"::date
        AND public."CAPACITA_SIMULATE"."COD_SIGLA_PROVINCIA" = public."output_capacity_setting_mock"."COD_SIGLA_PROVINCIA"
        AND public."CAPACITA_SIMULATE"."PRODUCT_890" = public."output_capacity_setting_mock"."PRODUCT_890"
        AND public."CAPACITA_SIMULATE"."PRODUCT_AR" = public."output_capacity_setting_mock"."PRODUCT_AR"
        AND public."CAPACITA_SIMULATE"."SUM_MONTHLY_ESTIMATE" = 
            (COALESCE(public."output_capacity_setting_mock"."SUM_MONTHLY_ESTIMATE_MOCK", 0) + COALESCE(public."output_capacity_setting_mock"."SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA", 0) 
            + COALESCE(public."output_capacity_setting_mock"."SUM_MONTHLY_ESTIMATE_DEFAULT", 0) + COALESCE(public."output_capacity_setting_mock"."COUNT_RESIDUI", 0))
        AND EXTRACT(MONTH FROM CAST(CONCAT("MESE_SIMULAZIONE",'-01') AS DATE)) = public."output_capacity_setting_mock"."MONTH_DELIVERY"
        WHERE (
            public."SIMULAZIONE"."PIANIFICAZIONE_POSTALIZZAZIONI" != 'Utilizza le commesse di default' 
            OR public."SIMULAZIONE"."POSTALIZZAZIONI_FUORI_COMMESSA" = TRUE
        ) 
        )
        SELECT * 
        FROM "OUTPUT_DEFAULT"
        UNION 
        SELECT * 
        FROM "OUTPUT_MOCK"
    """

    class Meta:
        db_table = 'output_modified_capacity_setting'
        managed = False


# VISTA output_tabella_picchi
class view_output_tabella_picchi(pg.View):
    id = models.AutoField(primary_key=True)
    SIMULAZIONE_ID = models.IntegerField(null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    TOT_PICCO = models.IntegerField(null=True)

    sql = """
        WITH "flag_picco_prov_recap" AS(
            SELECT
                public."OUTPUT_GRAFICO_REG_RECAP"."SIMULAZIONE_ID", 
                public."OUTPUT_GRAFICO_REG_RECAP"."PROVINCE",
                public."OUTPUT_GRAFICO_REG_RECAP"."REGIONE",
                public."OUTPUT_GRAFICO_REG_RECAP"."UNIFIED_DELIVERY_DRIVER",
                public."OUTPUT_GRAFICO_REG_RECAP"."SETTIMANA_DELIVERY",
                CASE 
                    WHEN public."OUTPUT_GRAFICO_REG_RECAP"."COUNT_REQUEST" >= public."CAPACITA_SIMULATE"."CAPACITY"
                        THEN 1
                        ELSE 0
                END AS "FLAG_PICCO"
            FROM public."OUTPUT_GRAFICO_REG_RECAP"
            LEFT JOIN public."CAPACITA_SIMULATE"
                ON public."OUTPUT_GRAFICO_REG_RECAP"."SIMULAZIONE_ID" = public."CAPACITA_SIMULATE"."SIMULAZIONE_ID"
                AND public."OUTPUT_GRAFICO_REG_RECAP"."UNIFIED_DELIVERY_DRIVER" = public."CAPACITA_SIMULATE"."UNIFIED_DELIVERY_DRIVER"
                AND public."OUTPUT_GRAFICO_REG_RECAP"."PROVINCE" = public."CAPACITA_SIMULATE"."COD_SIGLA_PROVINCIA"
                AND public."OUTPUT_GRAFICO_REG_RECAP"."SETTIMANA_DELIVERY" =  public."CAPACITA_SIMULATE"."ACTIVATION_DATE_FROM"
        )
        SELECT 
            ROW_NUMBER() OVER () AS id,
            "SIMULAZIONE_ID","PROVINCE","REGIONE", "UNIFIED_DELIVERY_DRIVER", 
            CASE 
                WHEN SUM("FLAG_PICCO") > 0 
                    THEN 1
                ELSE 0 
            END AS "TOT_PICCO"
        FROM "flag_picco_prov_recap"
        GROUP BY ("SIMULAZIONE_ID","PROVINCE","REGIONE", "UNIFIED_DELIVERY_DRIVER")
    """

    class Meta:
        db_table = 'output_tabella_picchi'
        managed = False


# VISTA output_grafico_mappa_picchi
class view_output_grafico_mappa_picchi(pg.View):
    id = models.AutoField(primary_key=True)
    SIMULAZIONE_ID = models.IntegerField(null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    PROP_PICCO = models.DecimalField(max_digits=6, decimal_places=4, null=True)
    FASCIA_PICCO = models.CharField(max_length=50, null=True)

    sql = """
        WITH "count_prov_recap" AS (
            SELECT 
                "SIMULAZIONE_ID","REGIONE", "UNIFIED_DELIVERY_DRIVER",
                SUM("TOT_PICCO") AS "TOT_PICCO_REG",
                COUNT(DISTINCT "PROVINCE") AS "COUNT_PROV"
            FROM public."output_tabella_picchi"
            GROUP BY ("SIMULAZIONE_ID","REGIONE", "UNIFIED_DELIVERY_DRIVER")
        )
        SELECT 
            ROW_NUMBER() OVER () AS id,
            *,
            "TOT_PICCO_REG" * 1.0 /"COUNT_PROV" AS "PROP_PICCO",
            CASE 
                WHEN "TOT_PICCO_REG" * 1.0 /"COUNT_PROV" < 0.0001
                    THEN 'No picchi'
                WHEN "TOT_PICCO_REG" * 1.0 /"COUNT_PROV" < 0.5
                    THEN '<50% picchi'
                ELSE '>=50% picchi'
            END AS "FASCIA_PICCO"
        FROM "count_prov_recap"
    """

    class Meta:
        db_table = 'output_grafico_mappa_picchi'
        managed = False


# VISTA view_tabella_sintesi_ente
class view_tabella_sintesi_ente(pg.View):
    id = models.AutoField(primary_key=True)
    SIMULAZIONE_ID = models.IntegerField(null=True)
    SENDER_PA_ID = models.CharField(max_length=80, null=True)
    SUM_COUNT_REQUEST = models.IntegerField(null=True)
    AVG_COUNT_REQUEST = models.DecimalField(max_digits=7, decimal_places=5, null=True)
    SUM_COUNT_RESIDUI = models.IntegerField(null=True)

    sql = """
    WITH "CTE_ENTI_MESE" AS
    (
        SELECT
            "SENDER_PA_ID", "SIMULAZIONE_ID", SUM("COUNT_REQUEST") AS "SUM_COUNT_REQUEST", AVG("COUNT_REQUEST") AS "AVG_COUNT_REQUEST" 
        FROM public."OUTPUT_GRAFICO_ENTE"
        GROUP BY "SENDER_PA_ID","SIMULAZIONE_ID"
    )
    SELECT 
        ROW_NUMBER() OVER () AS id,
        "CTE_ENTI_MESE".*, public."OUTPUT_RESIDUI_ENTE"."COUNT_RESIDUI" AS "SUM_COUNT_RESIDUI"
    FROM "CTE_ENTI_MESE"  
    LEFT JOIN public."OUTPUT_RESIDUI_ENTE"
        ON "CTE_ENTI_MESE"."SENDER_PA_ID" = public."OUTPUT_RESIDUI_ENTE"."SENDER_PA_ID"
        AND "CTE_ENTI_MESE"."SIMULAZIONE_ID" = public."OUTPUT_RESIDUI_ENTE"."SIMULAZIONE_ID"
    """

    class Meta:
        db_table = 'tabella_sintesi_ente'
        managed = False


# VISTA view_tabella_sintesi_reg_recap
class view_tabella_sintesi_reg_recap(pg.View):
    id = models.AutoField(primary_key=True)
    SIMULAZIONE_ID = models.IntegerField(null=True)
    PROVINCE = models.CharField(max_length=5, null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    PROVINCIA_RECAPITISTA = models.CharField(max_length=100, null=True)
    SUM_COUNT_REQUEST = models.IntegerField(null=True)
    AVG_COUNT_REQUEST = models.DecimalField(max_digits=7, decimal_places=5, null=True)
    SUM_COUNT_RESIDUI = models.IntegerField(null=True)
    SUM_COUNT_REQUEST_PRIMA_SETT_MESE_SUCC = models.IntegerField(null=True) 

    sql = """
    WITH "CTE_RECAPITISTI_MESE" AS
        (
            SELECT
                "SIMULAZIONE_ID","PROVINCE", "REGIONE", "UNIFIED_DELIVERY_DRIVER", "PROVINCIA_RECAPITISTA", SUM("COUNT_REQUEST") AS "SUM_COUNT_REQUEST", AVG("COUNT_REQUEST") AS "AVG_COUNT_REQUEST" 
            FROM public."OUTPUT_GRAFICO_REG_RECAP"
            GROUP BY "SIMULAZIONE_ID","PROVINCE", "REGIONE", "UNIFIED_DELIVERY_DRIVER", "PROVINCIA_RECAPITISTA" 
        )
    ,
        "CTE_RECAPITISTI_LUNEDI_MESE_SUCC" AS
        (
            SELECT 
                "SIMULAZIONE_ID","PROVINCE", "REGIONE", "UNIFIED_DELIVERY_DRIVER", "PROVINCIA_RECAPITISTA",
                ((DATE_TRUNC('month', MIN("SETTIMANA_DELIVERY")) + INTERVAL '1 month')::date 
            + ((8 - EXTRACT(isodow FROM (DATE_TRUNC('month', MIN("SETTIMANA_DELIVERY")) + INTERVAL '1 month')::date))::int % 7))::date AS "LUNEDI_MESE_SUCC"
            FROM public."OUTPUT_GRAFICO_REG_RECAP"
    GROUP BY "SIMULAZIONE_ID","PROVINCE", "REGIONE", "UNIFIED_DELIVERY_DRIVER", "PROVINCIA_RECAPITISTA"
        )
    ,
        "CTE_RECAPITISTI_MESE_SUM_PRIMA_SETT_MESE_SUCC" AS
        (
            SELECT 
                public."OUTPUT_GRAFICO_REG_RECAP"."SIMULAZIONE_ID",public."OUTPUT_GRAFICO_REG_RECAP"."PROVINCE", 
    public."OUTPUT_GRAFICO_REG_RECAP"."REGIONE", 
    public."OUTPUT_GRAFICO_REG_RECAP"."UNIFIED_DELIVERY_DRIVER", 
    public."OUTPUT_GRAFICO_REG_RECAP"."PROVINCIA_RECAPITISTA",
                SUM(public."OUTPUT_GRAFICO_REG_RECAP"."COUNT_REQUEST") AS "SUM_COUNT_REQUEST_PRIMA_SETT_MESE_SUCC"
            FROM public."OUTPUT_GRAFICO_REG_RECAP"
    INNER JOIN "CTE_RECAPITISTI_LUNEDI_MESE_SUCC"
        ON public."OUTPUT_GRAFICO_REG_RECAP"."PROVINCE" = "CTE_RECAPITISTI_LUNEDI_MESE_SUCC"."PROVINCE"
            AND public."OUTPUT_GRAFICO_REG_RECAP"."SIMULAZIONE_ID" = "CTE_RECAPITISTI_LUNEDI_MESE_SUCC"."SIMULAZIONE_ID"
            AND public."OUTPUT_GRAFICO_REG_RECAP"."REGIONE" = "CTE_RECAPITISTI_LUNEDI_MESE_SUCC"."REGIONE"
            AND public."OUTPUT_GRAFICO_REG_RECAP"."UNIFIED_DELIVERY_DRIVER" = "CTE_RECAPITISTI_LUNEDI_MESE_SUCC"."UNIFIED_DELIVERY_DRIVER"
            AND public."OUTPUT_GRAFICO_REG_RECAP"."SETTIMANA_DELIVERY" > "CTE_RECAPITISTI_LUNEDI_MESE_SUCC"."LUNEDI_MESE_SUCC"
            GROUP BY public."OUTPUT_GRAFICO_REG_RECAP"."SIMULAZIONE_ID",public."OUTPUT_GRAFICO_REG_RECAP"."PROVINCE", 
    public."OUTPUT_GRAFICO_REG_RECAP"."REGIONE", public."OUTPUT_GRAFICO_REG_RECAP"."UNIFIED_DELIVERY_DRIVER", 
    public."OUTPUT_GRAFICO_REG_RECAP"."PROVINCIA_RECAPITISTA"
        )
        SELECT 
            ROW_NUMBER() OVER () AS id,
            "CTE_RECAPITISTI_MESE".*, public."OUTPUT_RESIDUI_REG_RECAP"."COUNT_RESIDUI" AS "SUM_COUNT_RESIDUI", "CTE_RECAPITISTI_MESE_SUM_PRIMA_SETT_MESE_SUCC"."SUM_COUNT_REQUEST_PRIMA_SETT_MESE_SUCC"
        FROM "CTE_RECAPITISTI_MESE"
        LEFT JOIN "CTE_RECAPITISTI_MESE_SUM_PRIMA_SETT_MESE_SUCC"
            ON "CTE_RECAPITISTI_MESE"."PROVINCE" = "CTE_RECAPITISTI_MESE_SUM_PRIMA_SETT_MESE_SUCC"."PROVINCE"
            AND "CTE_RECAPITISTI_MESE"."SIMULAZIONE_ID" = "CTE_RECAPITISTI_MESE_SUM_PRIMA_SETT_MESE_SUCC"."SIMULAZIONE_ID"
            AND "CTE_RECAPITISTI_MESE"."REGIONE" = "CTE_RECAPITISTI_MESE_SUM_PRIMA_SETT_MESE_SUCC"."REGIONE"
            AND "CTE_RECAPITISTI_MESE"."UNIFIED_DELIVERY_DRIVER" = "CTE_RECAPITISTI_MESE_SUM_PRIMA_SETT_MESE_SUCC"."UNIFIED_DELIVERY_DRIVER"
        LEFT JOIN public."OUTPUT_RESIDUI_REG_RECAP"
            ON "CTE_RECAPITISTI_MESE"."PROVINCE" = public."OUTPUT_RESIDUI_REG_RECAP"."PROVINCE"
            AND "CTE_RECAPITISTI_MESE"."SIMULAZIONE_ID" = public."OUTPUT_RESIDUI_REG_RECAP"."SIMULAZIONE_ID"
            AND "CTE_RECAPITISTI_MESE"."REGIONE" = public."OUTPUT_RESIDUI_REG_RECAP"."REGIONE"
            AND "CTE_RECAPITISTI_MESE"."UNIFIED_DELIVERY_DRIVER" = public."OUTPUT_RESIDUI_REG_RECAP"."UNIFIED_DELIVERY_DRIVER"
    """

    class Meta:
        db_table = 'tabella_sintesi_reg_recap'
        managed = False

# VISTA view_vista_ente
class view_vista_ente(pg.View):
    id = models.AutoField(primary_key=True)
    DELIVERY_DATE = models.DateField(null=True)
    PA_ID = models.CharField(max_length=80, null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    PRODUCT_TYPE = models.CharField(max_length=3, null=True)
    SUM_MONTHLY_ESTIMATE = models.IntegerField(null=True)

    sql = """
    WITH "CTE_REGIONI_PROVINCE" AS
        (
            SELECT DISTINCT "REGIONE","COD_SIGLA_PROVINCIA"
            FROM  public."CAP_PROV_REG"
        ),
        "CTE_ENTI_REGIONALI" AS
        (
            SELECT 
                "PA_ID","REGIONE","PRODUCT_TYPE","DELIVERY_DATE", SUM("MONTHLY_ESTIMATE") AS "SUM_MONTHLY_ESTIMATE"
            FROM public."SENDER_LIMIT"
            LEFT JOIN "CTE_REGIONI_PROVINCE"
                ON "CTE_REGIONI_PROVINCE"."COD_SIGLA_PROVINCIA" = public."SENDER_LIMIT"."PROVINCE"
            GROUP BY "PA_ID","REGIONE","PRODUCT_TYPE","DELIVERY_DATE"
        )
    SELECT 
    ROW_NUMBER() OVER () AS id,
    *
    FROM "CTE_ENTI_REGIONALI" 
    WHERE "SUM_MONTHLY_ESTIMATE" > 0
    ORDER BY "SUM_MONTHLY_ESTIMATE" DESC, "REGIONE", "PA_ID", "PRODUCT_TYPE"
    """

    class Meta:
        db_table = 'vista_ente'
        managed = False



# VISTA view_vista_fornitore
class view_vista_fornitore(pg.View):
    id = models.AutoField(primary_key=True)
    DELIVERY_DATE = models.CharField(null=True,max_length=7)
    UNIFIED_DELIVERY_DRIVER = models.CharField(max_length=80, null=True)
    REGIONE = models.CharField(max_length=50, null=True)
    PRODUCT_TYPE = models.CharField(max_length=3, null=True)
    SUM_MONTHLY_ESTIMATE = models.IntegerField(null=True)

    sql = """
    WITH "CTE_CAPACITY" AS
    (
        SELECT
        "UNIFIED_DELIVERY_DRIVER","GEOKEY","PRODUCT_AR","PRODUCT_890",
                TO_CHAR("ACTIVATION_DATE_FROM", 'YYYY-MM') AS "DELIVERY_DATE"
            FROM public."DECLARED_CAPACITY"
            GROUP BY "UNIFIED_DELIVERY_DRIVER","GEOKEY","PRODUCT_AR","PRODUCT_890","DELIVERY_DATE"
    ),
    "CTE_REGIONI_PROVINCE" AS
        (
            SELECT DISTINCT "REGIONE","COD_SIGLA_PROVINCIA"
            FROM  public."CAP_PROV_REG"
        ),
    "CTE_CAPACITY_TEMP" AS
    (
        SELECT 
        "CTE_CAPACITY"."UNIFIED_DELIVERY_DRIVER", "CTE_REGIONI_PROVINCE"."REGIONE", public."SENDER_LIMIT"."PRODUCT_TYPE",
        "CTE_CAPACITY"."DELIVERY_DATE", SUM(public."SENDER_LIMIT"."MONTHLY_ESTIMATE") AS "SUM_MONTHLY_ESTIMATE" 
        FROM "CTE_CAPACITY" 
        LEFT JOIN "CTE_REGIONI_PROVINCE"
            ON "CTE_REGIONI_PROVINCE"."COD_SIGLA_PROVINCIA" = "CTE_CAPACITY"."GEOKEY"
        LEFT JOIN public."SENDER_LIMIT"
            ON public."SENDER_LIMIT"."PROVINCE" = "CTE_CAPACITY"."GEOKEY"
            AND ((public."SENDER_LIMIT"."PRODUCT_TYPE" = 'AR' and "CTE_CAPACITY"."PRODUCT_AR" = True)
            OR (public."SENDER_LIMIT"."PRODUCT_TYPE" = '890' and "CTE_CAPACITY"."PRODUCT_890" = True))
            AND (TO_CHAR(public."SENDER_LIMIT"."DELIVERY_DATE", 'YYYY-MM') = "CTE_CAPACITY"."DELIVERY_DATE")
        GROUP BY 
        "CTE_CAPACITY"."UNIFIED_DELIVERY_DRIVER","CTE_REGIONI_PROVINCE"."REGIONE", public."SENDER_LIMIT"."PRODUCT_TYPE",
        "CTE_CAPACITY"."DELIVERY_DATE"
    )
    SELECT 
    ROW_NUMBER() OVER () AS id,
    *
    FROM "CTE_CAPACITY_TEMP" 
    WHERE "SUM_MONTHLY_ESTIMATE" > 0 
    ORDER BY "UNIFIED_DELIVERY_DRIVER", "REGIONE", "PRODUCT_TYPE"
    """

    class Meta:
        db_table = 'vista_fornitore'
        managed = False