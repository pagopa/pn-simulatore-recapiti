from django.shortcuts import render, redirect
import json
from PagoPA.settings import *
from datetime import date, datetime, timedelta, timezone
from dateutil.relativedelta import relativedelta
from .models import *
from django.db.models import Q, F, Sum, Avg, Min, Max
from django.db.models.functions import Coalesce
from django.http import JsonResponse
from django.db import connection
from zoneinfo import ZoneInfo
import boto3
from botocore.config import Config
from django.utils.http import url_has_allowed_host_and_scheme
import csv
from django.http import HttpResponse
from django.views.decorators.gzip import gzip_page
import locale
locale.setlocale(locale.LC_ALL, 'it_IT.UTF-8')


def homepage(request):
    """
    Homepage che coincide con la pagina di riepilogo delle simulazioni effettuate
    """
    lista_simulazioni = table_simulazione.objects.exclude(STATO='Bozza').order_by('-START_TIMESTAMP')
    # recupero la lista degli id simulazione che hanno capacità simulate per CAP -> serve per capire su quali simulazioni mostrare il button download capacità per CAP 
    lista_idsimulazione_capacita_cap_disponibili = table_capacita_simulate_cap.objects.all().values_list('SIMULAZIONE_ID', flat=True).distinct()
    
    for singola_simulazione in lista_simulazioni:
        # Get ID per confronto con automatizzata
        singola_simulazione.automatizzata_da_confrontare = None
        monday_current_week = singola_simulazione.START_TIMESTAMP.date() - timedelta(days=singola_simulazione.START_TIMESTAMP.weekday())
        if singola_simulazione.TIPO_SIMULAZIONE == 'Automatizzata':
            previous_week_monday = monday_current_week - timedelta(days=7)
            if previous_week_monday.month == monday_current_week.month:
                simulazione_recuperata = table_simulazione.objects.filter(TIPO_SIMULAZIONE='Automatizzata',STATO='Lavorata',START_TIMESTAMP__date=previous_week_monday).order_by("-START_TIMESTAMP").first()
                if simulazione_recuperata:
                    singola_simulazione.automatizzata_da_confrontare = simulazione_recuperata.ID
        elif singola_simulazione.TIPO_SIMULAZIONE == 'Manuale':
            if singola_simulazione.START_TIMESTAMP.month == monday_current_week.month:
                simulazione_recuperata = table_simulazione.objects.filter(TIPO_SIMULAZIONE='Automatizzata',STATO='Lavorata',MESE_SIMULAZIONE=singola_simulazione.MESE_SIMULAZIONE).order_by("-START_TIMESTAMP").first()
                if simulazione_recuperata:
                    singola_simulazione.automatizzata_da_confrontare = simulazione_recuperata.ID

    context = {
        'lista_simulazioni': lista_simulazioni,
        'lista_idsimulazione_capacita_cap_disponibili': lista_idsimulazione_capacita_cap_disponibili
    }
    return render(request, "home.html", context)


def risultati(request, id_simulazione):
    """
    Pagina gestita utilizzando DASH che mostra i risultati di una simulazione
    """
    return render(request, "Simulatore/dashboard_risultati.html")

def confronto_risultati(request, id1, id2):
    """
    Pagina gestita utilizzando DASH che mostra i risultati a confronto di due simulazioni
    """
    return render(request, "Simulatore/dashboard_confronto_risultati.html")


def calendario(request):
    """
    Pagina che mostra il calendario delle simulazioni
    """
    return render(request, "calendario/calendario.html")

def bozze(request):
    """
    Pagina che mostra le simulazioni in uno stato di bozza
    """
    lista_bozze = table_simulazione.objects.filter(STATO='Bozza').order_by('-START_TIMESTAMP')
    context = {
        'lista_bozze': lista_bozze
    }
    return render(request, "simulazioni/bozze.html", context)

def nuova_simulazione(request, id_simulazione):
    """
    Pagina che permette all'utente di inserire una nuova simulazione
    """
    # Mese da simulare
    lista_mesi = recupero_lista_mesi_simulazione_univoci('nuova_simulazione')

    lista_regioni = table_cap_prov_reg.objects.values_list('REGIONE', flat=True).distinct().order_by('REGIONE')

    context = {
        'lista_mesi': lista_mesi,
        'lista_regioni': lista_regioni,
    }
    # New_from_old
    new_from_old = None
    if 'id' in request.GET:
        new_from_old = request.GET['id']
    # NUOVA SIMULAZIONE
    if id_simulazione == 'new' and new_from_old == None:
        context['simulazione_esistente'] = False
    # New_from_old
    elif id_simulazione == 'new' and new_from_old != None:
        simulazione_selezionata = table_simulazione.objects.get(ID = new_from_old)
        tabelle_mock = costruisci_postalizzazioni_salvate(simulazione_selezionata.ID)
        simulazione_selezionata.new_from_old = True
        context['simulazione_selezionata'] = simulazione_selezionata
        context['simulazione_esistente'] = False
        context['tabelle_mock'] = tabelle_mock
    # MODIFICA SIMULAZIONE
    else:
        simulazione_selezionata = table_simulazione.objects.get(ID = id_simulazione)
        tabelle_mock = costruisci_postalizzazioni_salvate(simulazione_selezionata.ID)
        simulazione_selezionata.new_from_old = False
        context['simulazione_selezionata'] = simulazione_selezionata
        context['simulazione_esistente'] = True
        context['tabelle_mock'] = tabelle_mock
    return render(request, "simulazioni/nuova_simulazione.html", context)

def salva_simulazione(request):
    """
    Gestione del salvataggio di una simulazione
    """
    last_update_timestamp = datetime.now(ZoneInfo("Europe/Rome")).strftime('%Y-%m-%d %H:%M:%S')
    tipo_simulazione = 'Manuale'
    # recupero parametri dalla pagina html
    nome_simulazione,descrizione_simulazione,timestamp_esecuzione,tipo_trigger,stato,mese_da_simulare,tipo_capacita_da_modificare,capacita_json,lista_tabelle_mock,flag_residui = recupero_parametri_input_utente(request)
    if request.POST['id_simulazione'] == '':
        # caso salva_bozza sullo step 1
        id_simulazione_salvata = salvataggio_db_nuova_simulazione(nome_simulazione,descrizione_simulazione,stato,tipo_trigger,timestamp_esecuzione,mese_da_simulare,tipo_capacita_da_modificare,tipo_simulazione,flag_residui)
    else:
        # caso nuova simulazione avviata o salva bozza su step 2/3 aggiornamento simulazione esistente sul db (tabella SIMULAZIONE)
        id_simulazione_salvata = aggiornamento_db_simulazione_esistente(request.POST['id_simulazione'],nome_simulazione,descrizione_simulazione,stato,tipo_trigger,timestamp_esecuzione,mese_da_simulare,tipo_capacita_da_modificare,tipo_simulazione,flag_residui)
        # rimuoviamo eventuali vecchi dati in tabella per aggiungere i nuovi
        table_sender_limit_mock.objects.filter(SIMULAZIONE_ID = id_simulazione_salvata).delete()
        salvataggio_tabelle_mock(lista_tabelle_mock,id_simulazione_salvata,mese_da_simulare)
    # salvataggio sul db capacità modificate dall'utente (tabella CAPACITÀ SIMULATE)
    if mese_da_simulare != None and tipo_capacita_da_modificare != None:
        lista_all_capacita_modificate = table_capacita_simulate.objects.filter(SIMULAZIONE_ID = id_simulazione_salvata)
        lista_old_capacita_modificate = lista_all_capacita_modificate.exclude(ACTIVATION_DATE_TO__isnull=True)
        if lista_old_capacita_modificate:
            # ci sono già capacità sul db, dobbiamo effettuare upsert
            upsert_capacita_db(lista_all_capacita_modificate,lista_old_capacita_modificate,tipo_capacita_da_modificare,capacita_json,last_update_timestamp,id_simulazione_salvata)
        else:
            # non ci sono capacità nella tabella CAPACITA_SIMULATE, dobbiamo effettuare l'insert perché ci troviamo in una nuova simulazione
            inserimento_nuove_capacita_db(tipo_capacita_da_modificare,capacita_json,last_update_timestamp,id_simulazione_salvata)
        # aggiunta prodotti RS nella tabella CAPACITA_SIMULATE recuperandoli dalla tabella DECLARED_CAPACITY
        gestione_prodotti_rs(mese_da_simulare,tipo_capacita_da_modificare,last_update_timestamp,id_simulazione_salvata)
    # gestiamo il redirect dopo aver salvato la simulazione
    if request.POST['stato'] == 'Bozza':
        return redirect("bozze")
    elif request.POST['stato'] == 'Schedulata-Inlavorazione':
        return redirect("home")

def rimuovi_simulazione(request, id_simulazione):
    """
    Rimuove una simulazione esistente a partire dall'id_simulazione
    """
    # rimozione trigger eventbridge scheduler presente
    rimuovi_trigger_eventbridge_scheduler(id_simulazione)
    # il try-catch serve per evitare che .get non trovi nulla dando errore
    try:
        simulazione_da_rimuovere = table_simulazione.objects.get(ID=id_simulazione)
        table_capacita_simulate.objects.filter(SIMULAZIONE_ID=simulazione_da_rimuovere.ID).delete()
        table_sender_limit_mock.objects.filter(SIMULAZIONE_ID=simulazione_da_rimuovere.ID).delete()
        simulazione_da_rimuovere.delete()
    except:
        pass

    next_url = request.GET.get('next')

    if next_url and url_has_allowed_host_and_scheme(
        next_url,
        allowed_hosts={request.get_host()},
        require_https=request.is_secure(),
    ):
        return redirect(next_url)

    return redirect('/')


# AJAX
def ajax_recupero_capacita(request):
    """
    Questa funzione viene invocata tramite tecnologia AJAX e ci permette di recuperare le capacità

    Args:
        request (django.core.handlers.wsgi.WSGIRequest): oggetto creato da Django a partire dalla richiesta HTTP grezza che arriva dal server web e contiene l'input dell'utente
        
    Returns:
        bool: indica se stiamo recuperando le capacità per una nuova simulazione o vogliamo recuperare quelle di una simulazione esistente
        list of dict: contiene gli elementi da disporre nelle tabelle nello STEP 3 della pagina 'nuova_simulazione'
        string: BAU, Picco, Combinata, Produzione
    """
    # recuperiamo gli input dell'utente nello step 1 della nuova simulazione
    mese_da_simulare = request.GET['mese_da_simulare_selezionato']
    tipo_capacita_selezionata = request.GET['tipo_capacita_selezionata']
    id_simulazione = request.GET['id_simulazione']
    id_old_simulazione = request.GET['id_old_simulazione']
    get_modified_capacity = request.GET['get_modified_capacity']
    pianificazione_postalizzazioni = request.GET.get('pianificazione_postalizzazioni')
    checkbox_postalizzazioni_fuori_commessa = request.GET.get('checkbox_postalizzazioni_fuori_commessa')
    # calcolo del primo lunedì del mese successivo al mese selezionato dall'utente per la simulazione
    anno, mese = map(int, mese_da_simulare.split('-'))
    primo_lunedi_mese_successivo = date(anno, mese, 1) + relativedelta(months=+1)
    offset = (0 - primo_lunedi_mese_successivo.weekday()) % 7 # RICORDA: con weekday(), 0=lunedì, 6=domenica
    primo_lunedi_mese_successivo = str(primo_lunedi_mese_successivo + timedelta(days=offset))
    if request.accepts:
        if get_modified_capacity=='false':
            # NUOVA SIMULAZIONE
            if pianificazione_postalizzazioni == 'Utilizza le commesse di default' and checkbox_postalizzazioni_fuori_commessa == 'false':
                vista_sorgente = 'view_output_capacity_setting'
                lista_capacita_grezze = list(view_output_capacity_setting.objects.filter(MONTH_DELIVERY=mese).filter(Q(ACTIVATION_DATE_FROM__year=mese_da_simulare.split('-')[0], ACTIVATION_DATE_FROM__month=mese_da_simulare.split('-')[1]) | Q(ACTIVATION_DATE_FROM__year=primo_lunedi_mese_successivo.split('-')[0], ACTIVATION_DATE_FROM__month=primo_lunedi_mese_successivo.split('-')[1], ACTIVATION_DATE_FROM__day=primo_lunedi_mese_successivo.split('-')[2])).order_by('UNIFIED_DELIVERY_DRIVER','REGIONE','PROVINCIA','ACTIVATION_DATE_FROM').values())
            else:
                vista_sorgente = 'view_output_capacity_setting_mock'
                lista_capacita_grezze = list(view_output_capacity_setting_mock.objects.filter(SIMULAZIONE_ID = id_simulazione).filter(MONTH_DELIVERY=mese).order_by('UNIFIED_DELIVERY_DRIVER','REGIONE','PROVINCIA','ACTIVATION_DATE_FROM').values())
            nuova_simulazione = True
        else:
            # RECUPERIAMO LE CAPACITÀ DA UNA SIMULAZIONE ESISTENTE (per modifica simulazione, modifica bozza o new_from_old). Nota: escludiamo gli ACTIVATION_DATE_TO nulli inseriti nella prima fase di creazione della simulazione per capacità con ACTIVATION_DATE_TO NULL. Escludiamo anche PRODUCT_890 e PRODUCT_AR nulli perché riguardano le capacità recuperate a valle del run e capita nel caso di new_simulazione_from_old
            if id_old_simulazione != '':
                # caso new_from_old
                id_simulazione = id_old_simulazione
            vista_sorgente = 'view_output_modified_capacity_setting'
            lista_capacita_grezze = list(view_output_modified_capacity_setting.objects.filter(SIMULAZIONE_ID = id_simulazione).exclude(ACTIVATION_DATE_TO__isnull=True).exclude(PRODUCT_890__isnull=True).exclude(PRODUCT_AR__isnull=True).exclude(SUM_MONTHLY_ESTIMATE_DEFAULT__isnull=True).order_by('UNIFIED_DELIVERY_DRIVER','REGIONE','PROVINCIA','ACTIVATION_DATE_FROM').values())
            nuova_simulazione = False
        lista_output_capacity_setting = {}
        for item in lista_capacita_grezze:
            recapitista = item['UNIFIED_DELIVERY_DRIVER']
            regione = item['REGIONE']
            cod_sigla_provincia = item['COD_SIGLA_PROVINCIA']
            # PRODUCT TYPE: boolean, valori True/False
            product = ''
            if item['PRODUCT_890']:
                product += '890-'
            if item['PRODUCT_AR']:
                product += 'AR-'
            if product!='':
                product = product[:-1]
            if recapitista not in lista_output_capacity_setting:
                lista_output_capacity_setting[recapitista] = {}
            if regione+'_'+cod_sigla_provincia+'_'+product not in lista_output_capacity_setting[recapitista]:
                lista_output_capacity_setting[recapitista][regione+'_'+cod_sigla_provincia+'_'+product] = []
            provincia = item['PROVINCIA']
            if vista_sorgente=='view_output_capacity_setting':
                post_monthly_estimate_default = item['SUM_MONTHLY_ESTIMATE_DEFAULT']
                post_monthly_estimate_mock = None
                post_monthly_estimate_fuori_commessa = None
            elif vista_sorgente=='view_output_capacity_setting_mock':
                post_monthly_estimate_default = item['SUM_MONTHLY_ESTIMATE_DEFAULT']
                post_monthly_estimate_mock = item['SUM_MONTHLY_ESTIMATE_MOCK']
                post_monthly_estimate_fuori_commessa = item['SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA']
            elif vista_sorgente=='view_output_modified_capacity_setting':
                post_monthly_estimate_default = item['SUM_MONTHLY_ESTIMATE_DEFAULT']
                post_monthly_estimate_mock = item['SUM_MONTHLY_ESTIMATE_MOCK']
                post_monthly_estimate_fuori_commessa = item['SUM_MONTHLY_ESTIMATE_FUORI_COMMESSA']
            count_residui = item['COUNT_RESIDUI']
            production_capacity = item['PRODUCTION_CAPACITY'] if item['PRODUCTION_CAPACITY'] != None else 0
            peak_capacity = item['PEAK_CAPACITY']
            if nuova_simulazione:
                capacity = item['CAPACITY']
                original_capacity = capacity
            else:
                original_capacity = item['CAPACITY']
                capacity = item['MODIFIED_CAPACITY']
            activation_date_from = item['ACTIVATION_DATE_FROM']
            # se il primo lunedì del mese è il giorno 1 non la consideriamo come prima settimana. Questa cosa va fatta solamente per la prima settimana del mese corrente e non la prima del mese successivo
            if activation_date_from.day == 1 and activation_date_from.month == mese:
                continue
            activation_date_to = item['ACTIVATION_DATE_TO']
            lista_output_capacity_setting[recapitista][regione+'_'+cod_sigla_provincia+'_'+product].append(
                {
                    'regione': regione,
                    'provincia': provincia,
                    'cod_sigla_provincia': cod_sigla_provincia,
                    'post_monthly_estimate_default': post_monthly_estimate_default,
                    'post_monthly_estimate_mock': post_monthly_estimate_mock,
                    'post_monthly_estimate_fuori_commessa': post_monthly_estimate_fuori_commessa,
                    'count_residui': count_residui,
                    'product': product,
                    'activation_date_from': activation_date_from,
                    'activation_date_to': activation_date_to,
                    'capacity': capacity,
                    'peak_capacity': peak_capacity,
                    'production_capacity': production_capacity,
                    'original_capacity': original_capacity
                }
            )
        # per ogni tipo di estimate (default, mock, fuori_commessa), calcoliamo il numero di postalizzazioni settimanali (post_weekly_estimate) come post_monthly_estimate distribuita sul numero di settimane per ogni recapitista-regione-provincia-prodotto. Quindi postalizzazioni mensili diviso il numero di settimane nel mese
        for recapitista,dizionario_reg_prov_prod in lista_output_capacity_setting.items():
            for righe_tabella in dizionario_reg_prov_prod.values():
                # calcoliamo quante settimane ci sono nel mese escludendo le righe aggiunte nel caso di modifica simulazione o new_from_old
                numero_settimane_nel_mese = 0
                for singola_riga in righe_tabella:
                    if singola_riga['post_monthly_estimate_default'] != 0:
                        numero_settimane_nel_mese += 1
                for singola_riga in righe_tabella:
                    if singola_riga['post_monthly_estimate_default'] and singola_riga['post_monthly_estimate_default']!=0:
                        singola_riga['post_weekly_estimate_default'] = int(round(singola_riga['post_monthly_estimate_default'] / numero_settimane_nel_mese, 0))
                    else:
                        singola_riga['post_weekly_estimate_default'] = 0
                    if singola_riga['post_monthly_estimate_mock'] and singola_riga['post_monthly_estimate_mock']!=0:
                        singola_riga['post_weekly_estimate_mock'] = int(round(singola_riga['post_monthly_estimate_mock'] / numero_settimane_nel_mese, 0)) if singola_riga['post_monthly_estimate_mock'] != None else None
                    else:
                        singola_riga['post_weekly_estimate_mock'] = None
                    if singola_riga['post_monthly_estimate_fuori_commessa'] and singola_riga['post_monthly_estimate_fuori_commessa']!=0:
                        singola_riga['post_weekly_estimate_fuori_commessa'] = int(round(singola_riga['post_monthly_estimate_fuori_commessa'] / numero_settimane_nel_mese, 0)) if singola_riga['post_monthly_estimate_fuori_commessa'] != None else None
                    else:
                        singola_riga['post_weekly_estimate_fuori_commessa'] = None
    return JsonResponse({'nuova_simulazione':nuova_simulazione, 'lista_output_capacity_setting': lista_output_capacity_setting, 'tipo_capacita_selezionata': tipo_capacita_selezionata})



def ajax_recupero_simulazioni_da_confrontare(request):
    """
    Questa funzione viene invocata tramite tecnologia AJAX e ci permette di recuperare le simulazioni da confrontare a partire da un id_simulazione ed un mese_simulazione 

    Args:
        request (django.core.handlers.wsgi.WSGIRequest): oggetto creato da Django a partire dalla richiesta HTTP grezza che arriva dal server web e contiene l'input dell'utente
        
    Returns:
        list: simulazioni confrontabili
    """
    id_simulazione = request.GET['id_simulazione']
    mese_simulazione = request.GET['mese_simulazione']
    lista_simulazioni_da_confrontare = list(table_simulazione.objects.filter(STATO='Lavorata',MESE_SIMULAZIONE=mese_simulazione).exclude(ID=id_simulazione).values())
    return JsonResponse({'context': lista_simulazioni_da_confrontare})  



def recupero_province(request):
    """
    Questa funzione recupera le province a partire da una regione selezionata dall'utente

    Args:
        request (django.core.handlers.wsgi.WSGIRequest): oggetto creato da Django a partire dalla richiesta HTTP grezza che arriva dal server web e contiene l'input dell'utente
        
    Returns:
        list: province recuperate a partire da una regione selezionata
    """
    regione = request.GET.get('regione')
    if regione:
        lista_province = list(table_cap_prov_reg.objects.filter(REGIONE=regione).values_list('PROVINCIA', flat=True).distinct().order_by('PROVINCIA'))
        return JsonResponse(lista_province, safe=False)
    return JsonResponse([], safe=False)

def ajax_recupero_data_residui(request):
    """
    Questa funzione viene invocata tramite tecnologia AJAX e ci permette di recuperare la data dei residui

    Args:
        request (django.core.handlers.wsgi.WSGIRequest): oggetto creato da Django a partire dalla richiesta HTTP grezza che arriva dal server web e contiene l'input dell'utente
        
    Returns:
        string: data residui in formato yyyy-mm-dd, None se non è previsto il recupero dei residui
    """
    select_mese_da_simulare = request.GET['select_mese_da_simulare']
    radiobox_now = request.GET['radiobox_now']
    if radiobox_now == 'true':
        data_residui = gestione_residui(date.today(), calcolo_prima_settimana(select_mese_da_simulare))
    else:
        input_datetime_schedule = request.GET['input_datetime_schedule']
        data_residui = gestione_residui(datetime.strptime(input_datetime_schedule, '%d/%m/%Y %H:%M').date(), calcolo_prima_settimana(select_mese_da_simulare))
    return JsonResponse({'data_residui': data_residui})


def ajax_salvataggio_simulazione_step1(request):
    """
    Questa funzione viene invocata tramite tecnologia AJAX e permette di salvare come bozza una nuova simulazione quando si passa dallo STEP 1 allo STEP 2

    Args:
        request (django.core.handlers.wsgi.WSGIRequest): oggetto creato da Django a partire dalla richiesta HTTP grezza che arriva dal server web e contiene l'input dell'utente
        
    Returns:
        int: identificativo univoco della simulazione salvata
    """
    nome = request.GET.get('bozza_nome_simulazione')
    descrizione = request.GET.get('bozza_descrizione_simulazione')
    stato = 'Bozza'
    radiobox_now = request.GET.get('bozza_radiobox_now')
    radiobox_schedule = request.GET.get('bozza_radiobox_schedule')
    flag_residui = True if request.GET.get('bozza_radiobox_residui_si')=='true' else False
    input_datetime_schedule = request.GET.get('input_datetime_schedule')
    if radiobox_now == 'true':
        tipo_trigger = 'Now'
        timestamp_esecuzione = datetime.now(ZoneInfo("Europe/Rome")).strftime('%Y-%m-%d %H:%M:%S')
    elif radiobox_schedule == 'true':
        tipo_trigger = 'Schedule'
        timestamp_esecuzione = datetime.strptime(input_datetime_schedule, "%d/%m/%Y %H:%M")        
    else:
        tipo_trigger = None
        timestamp_esecuzione = None
    mese_da_simulare = request.GET.get('bozza_mese_da_simulare')
    tipo_capacita_da_modificare = None
    tipo_simulazione = 'Manuale'
    id_simulazione_salvata = salvataggio_db_nuova_simulazione(nome, descrizione, stato, tipo_trigger, timestamp_esecuzione, mese_da_simulare, tipo_capacita_da_modificare, tipo_simulazione, flag_residui)
    return JsonResponse({'id_simulazione_salvata': id_simulazione_salvata.ID})


def ajax_salvataggio_dati_tabelle_mock(request):
    id_simulazione = request.GET.get('id_simulazione')
    lista_tabelle_mock = request.GET.get('dati_tabelle_mock')
    simulazione_di_riferimento = table_simulazione.objects.get(ID=id_simulazione)
    # aggiorniamo l'istanza simulazione con le scelte dell'utente nello STEP 2
    simulazione_di_riferimento.PIANIFICAZIONE_POSTALIZZAZIONI = request.GET.get('pianificazione_postalizzazioni')
    simulazione_di_riferimento.POSTALIZZAZIONI_FUORI_COMMESSA = True if request.GET.get('checkbox_postalizzazioni_fuori_commessa')=='true' else False
    simulazione_di_riferimento.save()
    # rimuoviamo eventuali vecchi dati in tabella per aggiungere i nuovi
    table_sender_limit_mock.objects.filter(SIMULAZIONE_ID = id_simulazione).delete()
    salvataggio_tabelle_mock(lista_tabelle_mock,simulazione_di_riferimento,simulazione_di_riferimento.MESE_SIMULAZIONE)
    return JsonResponse({'esito':200})
    

def calcolo_numero_settimana_attuale_nel_mese(data_simulazione):
    """
    Funzione che calcola e restituisce il numero della settimana nel mese

    Args:
        data_simulazione (date): data a partire dalla quale calcolare il numero della settimana nel mese
    
    Note:
        - 0=prima settimana, 1=seconda settimana, ...
        - se il primo del mese è lunedì, la prima settimana la segna come 0
        - se il primo del mese non è lunedì, la seconda settimana inizia dal primo lunedì

    Returns:
        int: numero della settimana nel mese
    """
    # recuperiamo la data odierna
    data_input = data_simulazione
    # calcoliamo il primo giorno del mese corrente
    primo_del_mese = data_input.replace(day=1)
    # calcoliamo giorno della settimana del primo del mese (RICORDA: con weekday(), 0=lunedì, 6=domenica)
    offset = primo_del_mese.weekday()
    # calcoliamo numero settimana nel mese
    numero_settimana = (data_input.day + offset - 1) // 7
    return numero_settimana

def gestione_residui(data_simulazione, prima_settimana_simulazione_string):
    """
    Funzione che gestisce la logica dei residui e ritorna la data dei residui

    Args:
        data_simulazione (date): data in cui partirà la simulazione manuale, nel formato yyyy-MM-dd
        prima_settimana_simulazione_string (string): data della prima settimana di simulazione, nel formato yyyy-MM-dd
    
    Returns:
        string: data residui in formato yyyy-mm-dd
    """
    prima_settimana_simulazione = date.fromisoformat(prima_settimana_simulazione_string)
    # controlliamo se vogliamo simulare il mese in cui ci troviamo, un mese passato o il mese successivo
    if (prima_settimana_simulazione.year,prima_settimana_simulazione.month) == (data_simulazione.year,data_simulazione.month):
        # SIMULAZIONE MESE CORRENTE
        if calcolo_numero_settimana_attuale_nel_mese(data_simulazione) == 0:
            # caso in cui siamo nella prima settimana, quindi il mese inizia con lunedì oppure il mese inizia a cavallo con la fine del precedente
            delivery_date_residui = prima_settimana_simulazione - timedelta(days=7)
        else:
            # caso in cui siamo dalla seconda settimana in poi
            delivery_date_residui = prima_settimana_simulazione
        # se siamo al lunedì della settimana corrente devo considerare quella precedente perché pianificazione gira il lunedì
        if data_simulazione==delivery_date_residui:
            delivery_date_residui = delivery_date_residui - timedelta(days=7)
    elif (prima_settimana_simulazione.year,prima_settimana_simulazione.month) > (data_simulazione.year,data_simulazione.month):
        # SIMULAZIONE MESE FUTURO CUT-OFF (ricorda: da requisito, recuperiamo i residui solo se simuliamo il mese successivo)
        if prima_settimana_simulazione.year == data_simulazione.year and ((prima_settimana_simulazione.month - data_simulazione.month) == 1):
            delivery_date_residui = data_simulazione - timedelta(days=data_simulazione.weekday())
            # se siamo al lunedì della settimana corrente devo considerare quella precedente perché pianificazione gira il lunedì
            if data_simulazione==delivery_date_residui:
                delivery_date_residui = delivery_date_residui - timedelta(days=7)   
        else:
            delivery_date_residui = None
    else:
        # SIMULAZIONE MESE PASSATO
        delivery_date_residui = prima_settimana_simulazione
    return delivery_date_residui


def recupero_lista_mesi_simulazione_univoci(pagina_target):
    """
    Questa funzione recupera la lista dei mesi univoci che l'utente può scegliere per creare una nuova simulazione o per la filtrare la vista ente/fornitore

    Args:
    pagina_target (string): indica se i mesi univoci da recuperare servono per creare una nuova simulazione o per la filtrare la vista ente/fornitore

    Returns:
        list of tuple: mesi univoci dove il primo elmento della tupla è nel formato yyyy-MM mentre il secondo elemento della tupla contiene il mese scritto per esteso e l'anno in formato yyyy
    """
    with connection.cursor() as cursor:
        if pagina_target == 'nuova_simulazione':
            # AMBIENTE DI DEV
            cursor.execute("""
                SELECT DISTINCT TO_CHAR("DELIVERY_DATE", 'yyyy-MM') as anno_mese
                FROM public."SENDER_LIMIT"
                ORDER BY anno_mese
            """)
            # AMBIENTE DI PROD
            '''
            cursor.execute("""
                SELECT DISTINCT TO_CHAR("DELIVERY_DATE", 'yyyy-MM') as anno_mese
                FROM public."SENDER_LIMIT"
                WHERE EXTRACT(MONTH FROM "DELIVERY_DATE") >= EXTRACT(MONTH FROM now()) and EXTRACT(YEAR FROM "DELIVERY_DATE") >= EXTRACT(YEAR FROM now())
                ORDER BY anno_mese
            """)
            '''
        else:
            cursor.execute("""
                SELECT DISTINCT TO_CHAR("DELIVERY_DATE", 'yyyy-MM') as anno_mese
                FROM public."SENDER_LIMIT"
                ORDER BY anno_mese
            """)
        lista_mesi = []
        for row in cursor.fetchall():
            data_formattata = datetime.strptime(row[0], '%Y-%m').date().strftime("%B %Y").capitalize()
            lista_mesi.append((row[0],data_formattata))
        return lista_mesi #esempio lista_mesi: [('2026-02', 'Febbraio 2026'), ('2026-03', 'Marzo 2026'), ('2026-04', 'Aprile 2026'), ('2026-05', 'Maggio 2026')]



def calcolo_prima_settimana(data_string):
    """
    Questa funzione calcola il primo lunedì del mese corrente da considerare per la simulazione
    
    Args:
        data_string (string): anno-mese (formato yyyy-MM) dal quale partire per calcolare la prima settimana

    Returns:
        string: data del primo lunedì del mese da considerare, formato yyyy-MM-dd
    """
    # from string to datetime
    dt = datetime.strptime(data_string, "%Y-%m")
    # prendiamo il primo giorno del mese
    first_day = datetime(dt.year, dt.month, 1)
    # giorno della settimana (lunedì=0, ... domenica=6)
    offset = (0 - first_day.weekday()) % 7
    # ATTENZIONE: se il primo giorno del mese è lunedì prendiamo come prima settimana utile il secondo lunedì del mese
    if first_day.weekday()==0:
        offset += 7
    first_monday = first_day + timedelta(days=offset)
    return str(first_monday.date())



def crea_trigger_eventbridge_scheduler(id_simulazione, mese_da_simulare, tipo_trigger, timestamp_esecuzione, flag_residui):
    """
    Questa funzione crea un nuovo trigger eventbridge scheduler su AWS
    
    Args:
        id_simulazione (string): identificativo univoco della simulazione di riferimento
        mese_da_simulare (string): mese della simulazione da salvare sul db, formato yyyy-MM
        tipo_trigger (string):  tipo trigger della simulazione aggiornato da salvare sul db
        timestamp_esecuzione (datetime): datetime now nel formato yyyy-MM-dd HH:mm:ss
        flag_residui (boolean): flag selezionabile nello STEP 1 che consente all'utente di decidere se recuperare o meno i residui durante la simulazione
    """
    settimana_del_mese_simulazione = calcolo_prima_settimana(mese_da_simulare)
    config = Config(retries={'mode': 'standard', 'max_attempts': 10})
    client = boto3.client("scheduler", region_name="eu-south-1", config=config)
    # parametri da passare alla step function
    payload = {
        "mese_simulazione": settimana_del_mese_simulazione, # formato yyyy-MM-dd
        "id_simulazione_manuale": str(id_simulazione),
        "tipo_simulazione": "Manuale",
        "gestione_residui_simulazione": 1 if flag_residui else 0
    }
    if tipo_trigger=='Now':
        schedule_time = (datetime.now(ZoneInfo("Europe/Rome")) + timedelta(minutes=2)).astimezone(timezone.utc).replace(tzinfo=None).replace(microsecond=0).isoformat()
    else:
        schedule_time = timestamp_esecuzione.astimezone(timezone.utc).replace(tzinfo=None).replace(microsecond=0).isoformat()
    schedule_name = f"pn-simulatore-recapiti-SimulazioneManualeId{id_simulazione}"
    response = client.create_schedule(
        Name=schedule_name,
        ScheduleExpression=f"at({schedule_time})",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={
            "Arn": STEP_FUNCTION_ARN,
            "RoleArn": ROLE_EVENTBRIDGE_STARTEXECUTIONSF_ARN,
            "Input": json.dumps(payload),
        },
        ActionAfterCompletion="DELETE"
    ) 


def modifica_trigger_eventbridge_scheduler(id_simulazione, mese_da_simulare, tipo_trigger, timestamp_esecuzione, flag_residui):
    """
    Questa funzione modifica un trigger eventbridge scheduler esistente su AWS
    
    Args:
        id_simulazione (string): identificativo univoco della simulazione di riferimento
        mese_da_simulare (string): mese della simulazione da salvare sul db, formato yyyy-MM
        tipo_trigger (string):  tipo trigger della simulazione aggiornato da salvare sul db
        timestamp_esecuzione (datetime): datetime now nel formato yyyy-MM-dd HH:mm:ss
        flag_residui (boolean): flag selezionabile nello STEP 1 che consente all'utente di decidere se recuperare o meno i residui durante la simulazione
    """
    settimana_del_mese_simulazione = calcolo_prima_settimana(mese_da_simulare)
    config = Config(retries={'mode': 'standard', 'max_attempts': 10})
    client = boto3.client("scheduler", region_name="eu-south-1", config=config)
    # parametri da passare alla step function
    payload = {
        "mese_simulazione": settimana_del_mese_simulazione, # formato yyyy-MM-dd
        "id_simulazione_manuale": str(id_simulazione),
        "tipo_simulazione": "Manuale",
        "gestione_residui_simulazione": 1 if flag_residui else 0
    }
    if tipo_trigger=='Now':
        schedule_time = (datetime.now(ZoneInfo("Europe/Rome")) + timedelta(minutes=2)).astimezone(timezone.utc).replace(tzinfo=None).replace(microsecond=0).isoformat()
    else:
        schedule_time = timestamp_esecuzione.astimezone(timezone.utc).replace(tzinfo=None).replace(microsecond=0).isoformat()
    schedule_name = f"pn-simulatore-recapiti-SimulazioneManualeId{id_simulazione}"
    response = client.update_schedule(
        Name=schedule_name,
        ScheduleExpression=f"at({schedule_time})",
        FlexibleTimeWindow={"Mode": "OFF"},
        Target={
            "Arn": STEP_FUNCTION_ARN,
            "RoleArn": ROLE_EVENTBRIDGE_STARTEXECUTIONSF_ARN,
            "Input": json.dumps(payload),
        },
        ActionAfterCompletion="DELETE"
    )

def rimuovi_trigger_eventbridge_scheduler(id_simulazione):
    """
    Questa funzione rimuove il trigger eventbridge scheduler su AWS
    
    Args:
        id_simulazione (string): identificativo univoco della simulazione di riferimento
    """
    config = Config(retries={'mode': 'standard', 'max_attempts': 10})
    client = boto3.client("scheduler", region_name="eu-south-1", config=config)
    try:
        schedule_name = f"pn-simulatore-recapiti-SimulazioneManualeId{id_simulazione}"
        client.delete_schedule(Name=schedule_name)
    except:
        pass

def recupero_parametri_input_utente(request):
    """
    Questa funzione gestisce il recupero dei parametri specificati dall'utente
    
    Args:
        request (django.core.handlers.wsgi.WSGIRequest): oggetto creato da Django a partire dalla richiesta HTTP grezza che arriva dal server web e contiene l'input dell'utente

    Returns:
        string: nome della simulazione inserito dall'utente
        string: descrizione della simulazione inserita dall'utente
        datetime: datetime dello start della simulazione nel formato yyyy-MM-dd HH:mm:ss
        string: schedule o now
        string: Bozza o Schedulata-Inlavorazione
        string: mese della simulazione scelto dall'utente, formato yyyy-MM
        string: BAU, Picco o Combinata
        dict: capacità inserite in input dall'utente con relative informazioni (regione,cod_sigla_provincia,product,postalizzazioni_mensili,postalizzazioni_settimanali,inizioPeriodoValidita,finePeriodoValidita,capacita_reale,flag_default,capacita_bau_originale)
        list: lista di dizionari dati delle tabelle MOCK
        bool: flag selezionabile nello STEP 1 che consente all'utente di decidere se recuperare o meno i residui durante la simulazione
    """
    nome_simulazione = request.POST['nome_simulazione']
    descrizione_simulazione = None
    if request.POST['descrizione_simulazione'] != '':
        descrizione_simulazione = request.POST['descrizione_simulazione']
    if 'radiobutton_trigger' in request.POST:
        if request.POST['radiobutton_trigger'] == 'now':
            timestamp_esecuzione = datetime.now(ZoneInfo("Europe/Rome")).strftime('%Y-%m-%d %H:%M:%S')
            tipo_trigger = 'Now'
        elif request.POST['radiobutton_trigger'] == 'schedule':
            timestamp_esecuzione = request.POST['schedule_datetime']
            timestamp_esecuzione = datetime.strptime(timestamp_esecuzione, "%d/%m/%Y %H:%M")
            tipo_trigger = 'Schedule'
    else:
        timestamp_esecuzione = None
        tipo_trigger = None
    flag_residui = None
    if 'residuo_radiobutton_trigger' in request.POST:
        flag_residui = True if request.POST['radiobutton_trigger']=='true' else False
    if request.POST['stato'] == 'Bozza':
        stato = 'Bozza'
    elif request.POST['stato'] == 'Schedulata-Inlavorazione':
        if tipo_trigger == 'Now':
            stato = 'In lavorazione'
        else:
            stato = 'Schedulata'
    mese_da_simulare = None
    if 'mese_da_simulare' in request.POST:
        mese_da_simulare = request.POST['mese_da_simulare']
    tipo_capacita_da_modificare = None
    if 'tipo_capacita_da_modificare' in request.POST:
        tipo_capacita_da_modificare = request.POST['tipo_capacita_da_modificare']
    # recuperiamo le capacità modificate dall'utente
    capacita_json = request.POST.get('capacita_json')
    lista_tabelle_mock = request.POST.get('dati_tabelle_mock')
    try:
        capacita_json = json.loads(capacita_json)
    except (TypeError, json.JSONDecodeError):
        capacita_json = {}
    return nome_simulazione,descrizione_simulazione,timestamp_esecuzione,tipo_trigger,stato,mese_da_simulare,tipo_capacita_da_modificare,capacita_json,lista_tabelle_mock,flag_residui

def salvataggio_db_nuova_simulazione(nome_simulazione,descrizione_simulazione,stato,tipo_trigger,timestamp_esecuzione,mese_da_simulare,tipo_capacita_da_modificare,tipo_simulazione, flag_residui):
    """
    Questa funzione gestisce il caso di inserimento sul db di una nuova simulazione
    
    Args:
        nome_simulazione (string): nome della simulazione da salvare sul db
        descrizione_simulazione (string): descrizione della simulazione da salvare sul db
        stato (string): stato della simulazione da salvare sul db
        tipo_trigger (string): tipo trigger della simulazione da salvare sul db
        timestamp_esecuzione (datetime): datetime dello start della simulazione nel formato yyyy-MM-dd HH:mm:ss
        mese_da_simulare (string): mese della simulazione da salvare sul db, formato yyyy-MM
        tipo_capacita_da_modificare (string): tipo capacità modificata della simulazione da salvare sul db
        tipo_simulazione (string): tipo trigger della simulazione da salvare sul db
        flag_residui (boolean): flag selezionabile nello STEP 1 che consente all'utente di decidere se recuperare o meno i residui durante la simulazione

    Returns:
        int: identificativo univoco della simulazione salvata
    """
    # salvataggio nuova simulazione sul DB
    id_simulazione_salvata = table_simulazione.objects.create(
        NOME = nome_simulazione,
        DESCRIZIONE = descrizione_simulazione,
        STATO = stato,
        TRIGGER = tipo_trigger,
        START_TIMESTAMP = timestamp_esecuzione,
        MESE_SIMULAZIONE = mese_da_simulare,
        TIPO_CAPACITA = tipo_capacita_da_modificare,
        TIPO_SIMULAZIONE = tipo_simulazione,
        FLAG_RESIDUI = flag_residui
    )
    if stato != 'Bozza':
        # try-except inserito perché potrebbero esserci errori durante la creazione del trigger eventbridge scheduler che non dipendono dalla webapp
        try:
            # creare nuovo trigger evendbridge scheduler one-shot che avvia la Step Function
            crea_trigger_eventbridge_scheduler(id_simulazione_salvata.ID, mese_da_simulare, tipo_trigger, timestamp_esecuzione, flag_residui)
        except:
            # eliminiamo il record appena inserito
            id_simulazione_salvata.delete()
            # ricreiamo l'eccezione originale triggerata nel try
            raise
    return id_simulazione_salvata

def salvataggio_tabelle_mock(lista_tabelle_mock,istanza_simulazione,mese_da_simulare):
    """
    Questa funzione gestisce il caso di inserimento sul db delle tabelle di mock inserite dall'utente nello STEP 2
    
    Args:
        lista_tabelle_mock (list): contiene la lista delle tabelle di mock da salvare sul db
        istanza_simulazione (table_simulazione): istanza della simulazione di riferimento
        mese_da_simulare (string): mese della simulazione di riferimento, formato yyyy-MM

    Returns:
        int: identificativo univoco della simulazione salvata
    """
    # salvataggio nuova tabella mock sul DB
    dati_mock = json.loads(lista_tabelle_mock)
    for elements in dati_mock:
        if elements["SUDDIVISIONE_GEOGRAFICA"] != "Italia":
            # .exists() envia um "EXISTS" otimizado diretamente para o banco de dados
            if table_cap_prov_reg.objects.filter(REGIONE=elements["SUDDIVISIONE_GEOGRAFICA"]).exists():
                geo = elements["SUDDIVISIONE_GEOGRAFICA"]
            else:
                geo = table_cap_prov_reg.objects.filter(
                    PROVINCIA=elements["SUDDIVISIONE_GEOGRAFICA"]
                ).values_list('COD_SIGLA_PROVINCIA', flat=True).distinct().order_by('COD_SIGLA_PROVINCIA') 
        else:
            geo = elements["SUDDIVISIONE_GEOGRAFICA"]

        table_sender_limit_mock.objects.create(
            SIMULAZIONE_ID = istanza_simulazione,
            DELIVERY_DATE = mese_da_simulare,
            PA_ID = elements["PA_ID"],
            MONTHLY_ESTIMATE = elements["MONTHLY_ESTIMATE"],
            PRODUCT_TYPE = elements["PRODUCT_TYPE"],
            SUDDIVISIONE_GEOGRAFICA = geo,
            LAST_UPDATE_TIMESTAMP = datetime.now(ZoneInfo("Europe/Rome")).strftime('%Y-%m-%d %H:%M:%S')
        )


def aggiornamento_db_simulazione_esistente(id_simulazione,nome_simulazione,descrizione_simulazione,stato,tipo_trigger,timestamp_esecuzione,mese_da_simulare,tipo_capacita_da_modificare,tipo_simulazione,flag_residui):
    """
    Questa funzione gestisce il caso di aggiornamento sul db di una simulazione esistente
    
    Args:
        id_simulazione (int): identificativo univoco della simulazione da modificare
        nome_simulazione (string): nome della simulazione aggiornato da salvare sul db
        descrizione_simulazione (string): descrizione della simulazione aggiornato da salvare sul db
        stato (string): stato della simulazione aggiornato da salvare sul db
        tipo_trigger (string): tipo trigger della simulazione aggiornato da salvare sul db
        timestamp_esecuzione (datetime): datetime dello start della simulazione nel formato yyyy-MM-dd HH:mm:ss
        mese_da_simulare (string): mese della simulazione aggiornato da salvare sul db, formato yyyy-MM
        tipo_capacita_da_modificare (string): tipo capacità modificata della simulazione aggiornato da salvare sul db
        tipo_simulazione (string): tipo trigger della simulazione aggiornato da salvare sul db
        flag_residui (boolean): flag selezionabile nello STEP 1 che consente all'utente di decidere se recuperare o meno i residui durante la simulazione

    Returns:
        int: identificativo univoco della simulazione modificata
    """
    # modifica simulazione sul DB
    simulazione_da_modificare = table_simulazione.objects.get(ID = id_simulazione)
    stato_precedente = simulazione_da_modificare.STATO
    simulazione_da_modificare.NOME = nome_simulazione
    simulazione_da_modificare.DESCRIZIONE = descrizione_simulazione
    simulazione_da_modificare.STATO = stato
    simulazione_da_modificare.TRIGGER = tipo_trigger
    simulazione_da_modificare.START_TIMESTAMP = timestamp_esecuzione
    simulazione_da_modificare.MESE_SIMULAZIONE = mese_da_simulare
    simulazione_da_modificare.TIPO_CAPACITA = tipo_capacita_da_modificare
    simulazione_da_modificare.TIPO_SIMULAZIONE = tipo_simulazione
    simulazione_da_modificare.FLAG_RESIDUI = flag_residui
    simulazione_da_modificare.save()
    id_simulazione_salvata = simulazione_da_modificare  
    if stato_precedente == 'Schedulata':
        if stato == 'Schedulata':
            # modificare trigger evendbridge scheduler one-shot esistente che avvia la Step Function
            modifica_trigger_eventbridge_scheduler(id_simulazione_salvata.ID, mese_da_simulare, tipo_trigger, timestamp_esecuzione, flag_residui)
        elif stato == 'Bozza':
            # rimozione trigger eventbridge scheduler presente
            rimuovi_trigger_eventbridge_scheduler(id_simulazione_salvata.ID)
    elif stato_precedente == 'Bozza':
        if stato == 'Schedulata' or stato == 'In lavorazione':
            # creare nuovo trigger evendbridge scheduler one-shot che avvia la Step Function
            crea_trigger_eventbridge_scheduler(id_simulazione_salvata.ID, mese_da_simulare, tipo_trigger, timestamp_esecuzione, flag_residui)
    return id_simulazione_salvata


def upsert_capacita_db(lista_all_capacita_modificate,lista_old_capacita_modificate,tipo_capacita_da_modificare,capacita_json,last_update_timestamp,id_simulazione_salvata):
    """
    Questa funzione aggiorna sul db le capacità scelte dall'utente
    
    Args:
        lista_all_capacita_modificate (list): lista capacità già presenti sul db, recuperate dalla tabella del db denominata 'CAPACITA_SIMULATE'
        lista_old_capacita_modificate (list): lista_all_capacita_modificate escluse le capacità con ACTIVATION_DATE_TO settata a NULL
        tipo_capacita_da_modificare (string): BAU, Picco o Combinata
        capacita_json (dict): capacità inserite in input dall'utente con relative informazioni (regione,cod_sigla_provincia,product,postalizzazioni_mensili,postalizzazioni_settimanali,inizioPeriodoValidita,finePeriodoValidita,capacita_reale,flag_default,capacita_bau_originale)
        last_update_timestamp (string): datetime now nel formato yyyy-MM-dd HH:mm:ss
        id_simulazione_salvata (int): identificativo univoco della simulazione di riferimento
    """
    lista_all_capacita_modificate.filter(ACTIVATION_DATE_TO__isnull=True).delete() # rimuoviamo vecchie capacità con ACTIVATION_DATE_TO NULL
    lista_nuove_capacita_da_salvare = [] # nuove capacità con ACTIVATION_DATE_TO NULL + eventuali capacità aggiuntive
    lookup = {}
    # existing_keys -> lista delle triplette recapitista,provincia,date_from già presenti
    existing_keys = set()
    for recapitista, righe_tabella in capacita_json.items():
        # e.g. righe_tabella: [{'regione': 'Abruzzo', 'cod_sigla_provincia': 'AQ', 'product': '890-AR', 'postalizzazioni_mensili': '460', 'postalizzazioni_settimanali': '153', 'inizioPeriodoValidita': '20/10/2025', 'finePeriodoValidita': '26/10/2025', 'capacita': '50', 'capacita_reale': '1500'}, {'regione': 'Abruzzo', 'cod_sigla_provincia': 'AQ', 'product': '890-AR', 'postalizzazioni_mensili': '460', 'postalizzazioni_settimanali': '153', 'inizioPeriodoValidita': '27/10/2025', 'finePeriodoValidita': '02/11/2025', 'capacita': '1500', 'capacita_reale': '1500'},...]
        # inizializzazione variabili che tengono conto dell'iterazione precedente per le capacità con ACTIVATION_DATE_TO NULL 
        recapregioneprovincia_precedente = None
        capacita_reale_precedente_prima_settimana = None
        capacita_reale_attuale_prima_settimana = None
        postalizzazioni_mensili_precedente = None
        postalizzazioni_settimanali_precedente = None
        activation_date_from_precedente = None
        product_890_precedente = None
        product_ar_precedente = None
        for row in righe_tabella:
            key = (recapitista, row["cod_sigla_provincia"], datetime.strptime(row['inizioPeriodoValidita']+' 00:00:00', '%d/%m/%Y %H:%M:%S'))
            lookup[key] = (row['finePeriodoValidita'],row['postalizzazioni_mensili'],row['regione'],row['product'],row['capacita'],row['capacita_reale'],row['flag_default'])
            # aggiornamento dati iterazione precedente e corrente
            recapregioneprovincia_corrente = recapitista+'__'+row['regione']+'__'+row['cod_sigla_provincia']
            postalizzazioni_mensili_corrente = row['postalizzazioni_mensili']
            postalizzazioni_settimanali_corrente = row['postalizzazioni_settimanali']
            activation_date_from_corrente = row['inizioPeriodoValidita']
            product_890_corrente = True if '890' in row['product'] else False
            product_ar_corrente = True if 'AR' in row['product'] else False
            # cattura capacità reale prima settimana di recapitista-recione-provincia
            if recapregioneprovincia_precedente != recapregioneprovincia_corrente:
                capacita_reale_precedente_prima_settimana = capacita_reale_attuale_prima_settimana
                # per tipo capacita "Combinata" dobbiamo impostare come capacità quella di BAU (di una delle settimane del mese selezionato, dato che sono uguali) per la capacità dopo l'ultima settimana (ACTIVATION_DATE_TO = None)
                if tipo_capacita_da_modificare == 'Combinata':
                    capacita_reale_attuale_prima_settimana = row['capacita_bau_originale']
                else:
                    capacita_reale_attuale_prima_settimana = row['capacita_reale']
            # capacità con ACTIVATION_DATE_TO NULL da aggiungere ad ogni recapitista-regione-provincia a partire dalla settimana successiva all'ultima specificata dall'utente
            if recapregioneprovincia_precedente != recapregioneprovincia_corrente and recapregioneprovincia_precedente != None:
                lista_nuove_capacita_da_salvare.append(
                    table_capacita_simulate(
                        UNIFIED_DELIVERY_DRIVER = recapregioneprovincia_precedente.split('__')[0],
                        ACTIVATION_DATE_FROM = datetime.strptime(activation_date_from_precedente+' 00:00:00', "%d/%m/%Y %H:%M:%S") + timedelta(days=7),
                        ACTIVATION_DATE_TO = None,
                        CAPACITY = capacita_reale_precedente_prima_settimana,
                        SUM_MONTHLY_ESTIMATE = postalizzazioni_mensili_precedente,
                        SUM_WEEKLY_ESTIMATE = postalizzazioni_settimanali_precedente,
                        REGIONE = recapregioneprovincia_precedente.split('__')[1],
                        COD_SIGLA_PROVINCIA = recapregioneprovincia_precedente.split('__')[2],
                        PRODUCT_890 = product_890_precedente,
                        PRODUCT_AR = product_ar_precedente,
                        LAST_UPDATE_TIMESTAMP = last_update_timestamp,
                        FLAG_DEFAULT = False if tipo_capacita_da_modificare == 'Picco' else True,
                        SIMULAZIONE_ID = id_simulazione_salvata
                    )
                )
            # aggiornamento dati iterazione precedente e corrente
            recapregioneprovincia_precedente = recapregioneprovincia_corrente
            postalizzazioni_mensili_precedente = postalizzazioni_mensili_corrente
            postalizzazioni_settimanali_precedente = postalizzazioni_settimanali_corrente
            activation_date_from_precedente = activation_date_from_corrente
            product_890_precedente = product_890_corrente
            product_ar_precedente = product_ar_corrente

        # capacità con ACTIVATION_DATE_TO NULL -> ultima riga prima di cambiare recapitista
        lista_nuove_capacita_da_salvare.append(
            table_capacita_simulate(
                UNIFIED_DELIVERY_DRIVER = recapitista,
                ACTIVATION_DATE_FROM = datetime.strptime(row['inizioPeriodoValidita']+' 00:00:00', "%d/%m/%Y %H:%M:%S") + timedelta(days=7),
                ACTIVATION_DATE_TO = None,
                CAPACITY = capacita_reale_attuale_prima_settimana,
                SUM_MONTHLY_ESTIMATE = row['postalizzazioni_mensili'],
                SUM_WEEKLY_ESTIMATE = row['postalizzazioni_settimanali'],
                REGIONE = row['regione'],
                COD_SIGLA_PROVINCIA = row['cod_sigla_provincia'],
                PRODUCT_890 = True if '890' in row['product'] else False,
                PRODUCT_AR = True if 'AR' in row['product'] else False,
                LAST_UPDATE_TIMESTAMP = last_update_timestamp,
                FLAG_DEFAULT = False if tipo_capacita_da_modificare == 'Picco' else True,
                SIMULAZIONE_ID = id_simulazione_salvata
            )
        )

    for singola_capacita in lista_old_capacita_modificate:
        key = (singola_capacita.UNIFIED_DELIVERY_DRIVER, singola_capacita.COD_SIGLA_PROVINCIA, singola_capacita.ACTIVATION_DATE_FROM)
        if key in lookup:
            singola_capacita.CAPACITY = lookup[key][4]
            singola_capacita.FLAG_DEFAULT = False if lookup[key][6] == '0' else True
            
        existing_keys.add(key)
    for key,riga in lookup.items():
        # e.g. key: ('Poste', 'FI', datetime.datetime(2025, 11, 3, 0, 0)) -> UNIFIED_DELIVERY_DRIVER, COD_SIGLA_PROVINCIA, ACTIVATION_DATE_FROM
        # e.g. riga: ('09/11/2025', '460', 'Abruzzo', '890-AR', '1000', '1000', 'BAU') -> ACTIVATION_DATE_TO, SUM_MONTHLY_ESTIMATE, REGIONE, PRODOTTI, capacità modificata dall'utente, capacita_reale
        if key not in existing_keys:
            recapitista, cod_sigla_provincia, activation_date_from = key
            lista_nuove_capacita_da_salvare.append(
                table_capacita_simulate(
                    UNIFIED_DELIVERY_DRIVER=recapitista,
                    COD_SIGLA_PROVINCIA=cod_sigla_provincia,
                    ACTIVATION_DATE_FROM=activation_date_from,
                    ACTIVATION_DATE_TO = datetime.strptime(riga[0]+' 23:59:59', '%d/%m/%Y %H:%M:%S'),
                    SUM_MONTHLY_ESTIMATE = riga[1],
                    SUM_WEEKLY_ESTIMATE = 0,
                    REGIONE = riga[2],
                    PRODUCT_890 = True if '890' in riga[3] else False,
                    PRODUCT_AR = True if 'AR' in riga[3] else False,
                    LAST_UPDATE_TIMESTAMP = last_update_timestamp,
                    CAPACITY=riga[4],
                    FLAG_DEFAULT = False if riga[6] == '0' else True,
                    SIMULAZIONE_ID = id_simulazione_salvata
                )
            )
    # aggiorniamo le righe esistenti per i campi "CAPACITY" e "FLAG_DEFAULT"
    table_capacita_simulate.objects.bulk_update(lista_old_capacita_modificate,["CAPACITY","FLAG_DEFAULT"])
    if len(lista_nuove_capacita_da_salvare) != 0:
        # inseriamo eventuali nuove righe
        table_capacita_simulate.objects.bulk_create(lista_nuove_capacita_da_salvare)


def inserimento_nuove_capacita_db(tipo_capacita_da_modificare,capacita_json,last_update_timestamp,id_simulazione_salvata):
    """
    Questa funzione inserisce sul db le capacità scelte dall'utente
    
    Args:
        tipo_capacita_da_modificare (string): BAU, Picco o Combinata
        capacita_json (dict): capacità inserite in input dall'utente con relative informazioni (regione,cod_sigla_provincia,product,postalizzazioni_mensili,postalizzazioni_settimanali,inizioPeriodoValidita,finePeriodoValidita,capacita_reale,flag_default,capacita_bau_originale)
        last_update_timestamp (string): datetime now nel formato yyyy-MM-dd HH:mm:ss
        id_simulazione_salvata (int): identificativo univoco della simulazione di riferimento
    """
    # scrittura sul db nella tabella CAPACITA_SIMULATE
    lista_capacita_da_salvare = []
    for recapitista, righe_tabella in capacita_json.items():
        # e.g. righe_tabella: [{'regione': 'Abruzzo', 'cod_sigla_provincia': 'AQ', 'product': '890-AR', 'postalizzazioni_mensili': '460', 'postalizzazioni_settimanali': '153', 'inizioPeriodoValidita': '20/10/2025', 'finePeriodoValidita': '26/10/2025', 'capacita': '50', 'capacita_reale': '1500'}, {'regione': 'Abruzzo', 'cod_sigla_provincia': 'AQ', 'product': '890-AR', 'postalizzazioni_mensili': '460', 'postalizzazioni_settimanali': '153', 'inizioPeriodoValidita': '27/10/2025', 'finePeriodoValidita': '02/11/2025', 'capacita': '1500', 'capacita_reale': '1500'},...]
        # inizializzazione variabile che tiene conto dell'iterazione precedente per le capacità con ACTIVATION_DATE_TO NULL
        recapregioneprovincia_precedente = None
        capacita_reale_precedente_prima_settimana = None
        capacita_reale_attuale_prima_settimana = None
        for singola_riga in righe_tabella:
            # aggiornamento dati iterazione corrente
            recapregioneprovincia_corrente = recapitista+'__'+singola_riga['regione']+'__'+singola_riga['cod_sigla_provincia']
            # cattura capacità reale prima settimana di recapitista-recione-provincia
            if recapregioneprovincia_precedente != recapregioneprovincia_corrente:
                capacita_reale_precedente_prima_settimana = capacita_reale_attuale_prima_settimana
                # per tipo capacita "Combinata" dobbiamo impostare come capacità quella di BAU (di una delle settimane del mese selezionato, dato che sono uguali) per la capacità dopo l'ultima settimana (ACTIVATION_DATE_TO = None)
                if tipo_capacita_da_modificare == 'Combinata':
                    capacita_reale_attuale_prima_settimana = singola_riga['capacita_bau_originale']
                else:
                    capacita_reale_attuale_prima_settimana = singola_riga['capacita_reale']
            # capacità con ACTIVATION_DATE_TO NULL da aggiungere ad ogni recapitista-regione-provincia a partire dalla settimana successiva all'ultima specificata dall'utente
            if recapregioneprovincia_precedente != recapregioneprovincia_corrente and recapregioneprovincia_precedente != None:
                lista_capacita_da_salvare.append(
                    table_capacita_simulate(
                        UNIFIED_DELIVERY_DRIVER = recapregioneprovincia_precedente.split('__')[0],
                        ACTIVATION_DATE_FROM = lista_capacita_da_salvare[-1].ACTIVATION_DATE_FROM + timedelta(days=7),
                        ACTIVATION_DATE_TO = None,
                        CAPACITY = capacita_reale_precedente_prima_settimana,
                        SUM_MONTHLY_ESTIMATE = lista_capacita_da_salvare[-1].SUM_MONTHLY_ESTIMATE,
                        SUM_WEEKLY_ESTIMATE = lista_capacita_da_salvare[-1].SUM_WEEKLY_ESTIMATE,
                        REGIONE = recapregioneprovincia_precedente.split('__')[1],
                        COD_SIGLA_PROVINCIA = recapregioneprovincia_precedente.split('__')[2],
                        PRODUCT_890 = lista_capacita_da_salvare[-1].PRODUCT_890,
                        PRODUCT_AR = lista_capacita_da_salvare[-1].PRODUCT_AR,
                        LAST_UPDATE_TIMESTAMP = last_update_timestamp,
                        FLAG_DEFAULT = False if tipo_capacita_da_modificare == 'Picco' else True,
                        SIMULAZIONE_ID = id_simulazione_salvata
                    )
                )
            # capacità modificate dall'utente (NON con ACTIVATION_DATE_TO NULL)
            lista_capacita_da_salvare.append(
                table_capacita_simulate(
                    UNIFIED_DELIVERY_DRIVER = recapitista,
                    ACTIVATION_DATE_FROM = datetime.strptime(singola_riga['inizioPeriodoValidita']+' 00:00:00', '%d/%m/%Y %H:%M:%S'),
                    ACTIVATION_DATE_TO = datetime.strptime(singola_riga['finePeriodoValidita']+' 23:59:59', '%d/%m/%Y %H:%M:%S'),
                    CAPACITY = singola_riga['capacita'],
                    SUM_MONTHLY_ESTIMATE = singola_riga['postalizzazioni_mensili'],
                    SUM_WEEKLY_ESTIMATE = singola_riga['postalizzazioni_settimanali'],
                    REGIONE = singola_riga['regione'],
                    COD_SIGLA_PROVINCIA = singola_riga['cod_sigla_provincia'],
                    PRODUCT_890 = True if '890' in singola_riga['product'] else False,
                    PRODUCT_AR = True if 'AR' in singola_riga['product'] else False,
                    LAST_UPDATE_TIMESTAMP = last_update_timestamp,
                    FLAG_DEFAULT = False if singola_riga['flag_default']=='0' else True,
                    SIMULAZIONE_ID = id_simulazione_salvata
                )
            )
            
            # aggiornamento dati iterazione precedente
            recapregioneprovincia_precedente = recapregioneprovincia_corrente
        
        # capacità con ACTIVATION_DATE_TO NULL -> ultima riga prima di cambiare recapitista
        lista_capacita_da_salvare.append(
            table_capacita_simulate(
                UNIFIED_DELIVERY_DRIVER = recapitista,
                ACTIVATION_DATE_FROM = datetime.strptime(singola_riga['inizioPeriodoValidita']+' 00:00:00', "%d/%m/%Y %H:%M:%S") + timedelta(days=7),
                ACTIVATION_DATE_TO = None,
                CAPACITY = capacita_reale_attuale_prima_settimana,
                SUM_MONTHLY_ESTIMATE = singola_riga['postalizzazioni_mensili'],
                SUM_WEEKLY_ESTIMATE = singola_riga['postalizzazioni_settimanali'],
                REGIONE = singola_riga['regione'],
                COD_SIGLA_PROVINCIA = singola_riga['cod_sigla_provincia'],
                PRODUCT_890 = True if '890' in singola_riga['product'] else False,
                PRODUCT_AR = True if 'AR' in singola_riga['product'] else False,
                LAST_UPDATE_TIMESTAMP = last_update_timestamp,
                FLAG_DEFAULT = False if tipo_capacita_da_modificare == 'Picco' else True,
                SIMULAZIONE_ID = id_simulazione_salvata
            )
        )           
    # inserimento sul db delle capacità modificate nella tabella CAPACITA_SIMULATE
    table_capacita_simulate.objects.bulk_create(lista_capacita_da_salvare)


def gestione_prodotti_rs(mese_da_simulare,tipo_capacita_da_modificare,last_update_timestamp,id_simulazione_salvata):
    """
    Questa funzione permette di aggiungere i prodotti RS nella tabella del db denominata 'CAPACITA_SIMULATE' recuperandoli dalla tabella del db denominata 'DECLARED_CAPACITY'

    Args:
        mese_da_simulare (string): mese di riferimento della simulazione, formato yyyy-MM
        tipo_capacita_da_modificare (string): BAU, Picco o Combinata
        last_update_timestamp (string): datetime now nel formato yyyy-MM-dd HH:mm:ss
        id_simulazione_salvata (int): identificativo univoco della simulazione di riferimento
    """
    # recupero record su tabella DECLARED CAPACITY con prodotti RS (non AR e non 890) con ACTIVATION_DATE_FROM uguale al primo lunedì di simulazione
    primo_lunedi_mese_corrente = calcolo_prima_settimana(mese_da_simulare)
    lista_prodotti_rs = table_declared_capacity.objects.filter(PRODUCT_890=False, PRODUCT_AR=False, PRODUCT_RS=True, ACTIVATION_DATE_FROM=primo_lunedi_mese_corrente+' 00:00:00')
    # inserimento su tabella CAPACITA_SIMULATE
    lista_capacita_rs_da_salvare = []
    for singola_capacita_rs in lista_prodotti_rs:
        if tipo_capacita_da_modificare=='BAU' or tipo_capacita_da_modificare=='Combinata':
            capacity_per_rs = singola_capacita_rs.CAPACITY
        else:
            capacity_per_rs = singola_capacita_rs.PEAK_CAPACITY
        lista_capacita_rs_da_salvare.append(
            table_capacita_simulate(
                UNIFIED_DELIVERY_DRIVER = singola_capacita_rs.UNIFIED_DELIVERY_DRIVER,
                ACTIVATION_DATE_FROM = primo_lunedi_mese_corrente+' 00:00:00',
                ACTIVATION_DATE_TO = None,
                CAPACITY = capacity_per_rs,
                SUM_MONTHLY_ESTIMATE = 0,
                SUM_WEEKLY_ESTIMATE = 0,
                REGIONE = None,
                COD_SIGLA_PROVINCIA = singola_capacita_rs.GEOKEY,
                PRODUCT_890 = False,
                PRODUCT_AR = False,
                LAST_UPDATE_TIMESTAMP = last_update_timestamp,
                FLAG_DEFAULT = False if tipo_capacita_da_modificare == 'Picco' else True,
                SIMULAZIONE_ID = id_simulazione_salvata
            )
        )
    table_capacita_simulate.objects.bulk_create(lista_capacita_rs_da_salvare)



@gzip_page # utile per comprimere la risposta
def download_capacita_per_provincia(request, id_simulazione, recupero_capacita_modificate):
    """
    Questa funzione viene chiamata quando l'utente vuole scaricare in formato csv le capacità per provincia (in toto o solamente quelle modificate), partendo dall'id_simulazione tramite il quale vengono recuperate le capacità per provincia

    Args:
        id_simulazione (string): identificativo univoco della simulazione
        recupero_capacita_modificate (string): ['true'/'false'] che permette di discriminare se fornire all'utente un csv di tutte le capacità per provincia o solamente di quelle modificate

    Returns:
        django.http.response.HttpResponse: contiene nome file, stream dell'oggett e url per il download
    """
    # creiamo la response con header csv
    response = HttpResponse(content_type='text/csv')
    if recupero_capacita_modificate == 'true':
        response['Content-Disposition'] = f'attachment; filename="CapacitaModificatePerProvincia_id{id_simulazione}.csv"'
    else:
        response['Content-Disposition'] = f'attachment; filename="CapacitaPerProvincia_id{id_simulazione}.csv"'
    # creiamo il writer csv
    writer = csv.writer(response, delimiter=';')
    # header del csv
    writer.writerow(['unifiedDeliveryDriver','geoKey','capacity','peakCapacity','activationDateFrom','activationDateTo','products'])
    # recuperiamo i record dal db
    if recupero_capacita_modificate == 'true':
        #lista_capacita = table_capacita_simulate.objects.filter(SIMULAZIONE_ID=id_simulazione, FLAG_DEFAULT=False).values("UNIFIED_DELIVERY_DRIVER","COD_SIGLA_PROVINCIA","CAPACITY","CAPACITY","ACTIVATION_DATE_FROM","ACTIVATION_DATE_TO","PRODUCT_890","PRODUCT_AR")
        lista_capacita = table_capacita_simulate.objects.filter(SIMULAZIONE_ID=id_simulazione, FLAG_DEFAULT=False).values('UNIFIED_DELIVERY_DRIVER','COD_SIGLA_PROVINCIA','CAPACITY','PRODUCT_890','PRODUCT_AR').annotate(
			ACTIVATION_DATE_FROM=Min('ACTIVATION_DATE_FROM'),
			ACTIVATION_DATE_TO=Max('ACTIVATION_DATE_TO')
		).values("UNIFIED_DELIVERY_DRIVER","COD_SIGLA_PROVINCIA","CAPACITY","CAPACITY","ACTIVATION_DATE_FROM","ACTIVATION_DATE_TO","PRODUCT_890","PRODUCT_AR")
    else:
        #lista_capacita = table_capacita_simulate.objects.filter(SIMULAZIONE_ID=id_simulazione).values("UNIFIED_DELIVERY_DRIVER","COD_SIGLA_PROVINCIA","CAPACITY","CAPACITY","ACTIVATION_DATE_FROM","ACTIVATION_DATE_TO","PRODUCT_890","PRODUCT_AR")
        lista_capacita = table_capacita_simulate.objects.filter(SIMULAZIONE_ID=id_simulazione).values('UNIFIED_DELIVERY_DRIVER','COD_SIGLA_PROVINCIA','CAPACITY','PRODUCT_890','PRODUCT_AR').annotate(
            ACTIVATION_DATE_FROM=Min('ACTIVATION_DATE_FROM'),
            ACTIVATION_DATE_TO=Max('ACTIVATION_DATE_TO')
        ).values("UNIFIED_DELIVERY_DRIVER","COD_SIGLA_PROVINCIA","CAPACITY","CAPACITY","ACTIVATION_DATE_FROM","ACTIVATION_DATE_TO","PRODUCT_890","PRODUCT_AR")
    
    # scriviamo sul file con chunk_size=1000
    for row in lista_capacita.iterator(chunk_size=1000):
        # questo filtro evita che vengano inseriti nel csv dei prodotti con AR e 890 settati a None
        if row['PRODUCT_890'] == None and row['PRODUCT_AR'] == None:
            continue
        else:
            formtted_row = elaborazione_capacita_per_provincia(row)
            writer.writerow([
                formtted_row['UNIFIED_DELIVERY_DRIVER'],
                formtted_row['COD_SIGLA_PROVINCIA'],
                formtted_row['CAPACITY'],
                formtted_row['CAPACITY'],
                formtted_row['ACTIVATION_DATE_FROM'],
                formtted_row['ACTIVATION_DATE_TO'],
                formtted_row['products']
            ])
    return response

def elaborazione_capacita_per_provincia(row):
    """
    Questa funzione riceve in input un dizionario, elabora alcuni campi (products, ACTIVATION_DATE_FROM e ACTIVATION_DATE_TO) e ritorna il dizionario modificato

    Args:
        row (dict): riga estratta dalla tabella del db denominata

    Returns:
        dict: input al quale sono stati rimossi gli oggetti 'PRODUCT_890' e 'PRODUCT_AR', aggiunto l'oggetto 'products' e modificati gli oggetti 'ACTIVATION_DATE_FROM' e 'ACTIVATION_DATE_TO'
    """
    # formattiamo il product
    product_list = ''
    if row['PRODUCT_890'] == True:
        product_list += '890,'
    if row['PRODUCT_AR'] == True:
        product_list += 'AR,'
    product_list += 'RS'
    # rimuoviamo gli ultimi 2 elementi da ogni riga recuperata dal db (product_890 e product_AR)
    del row['PRODUCT_890']
    del row['PRODUCT_AR']
    # aggiungiamo la stringa creata per il prodotto
    row['products'] = product_list
    # adattiamo la data al formato ISO 8601 in UTC -> yyyy-MM-ddTHH:mm:ss.000Z
    row['ACTIVATION_DATE_FROM'] = row['ACTIVATION_DATE_FROM'].replace(tzinfo=timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    if row['ACTIVATION_DATE_TO']!=None:
        row['ACTIVATION_DATE_TO'] = (row['ACTIVATION_DATE_TO'] + timedelta(milliseconds=999)).replace(tzinfo=timezone.utc).isoformat(timespec='milliseconds').replace('+00:00', 'Z')
    else:
        row['ACTIVATION_DATE_FROM'] = None
    return row 

def download_capacita_per_cap(request, id_simulazione, recupero_capacita_modificate):
    """
    Questa funzione viene chiamata quando l'utente vuole scaricare le capacità per CAP in formato csv. A partire dall'id_simulazione, viene creato un presigned URL del file csv su S3 che viene messo a disposizione dell'utente per il download

    Args:
        id_simulazione (string): identificativo univoco della simulazione
        recupero_capacita_modificate (string): ['true'/'false'] che permette di discriminare se fornire all'utente un csv di tutte le capacità per CAP o solamente di quelle modificate

    Returns:
        dict: presigned_url del file csv su S3; se non trovato ritorna 'None' come valore per la chiave presigned_url
    """    
    # creazione istanza client s3
    config = Config(retries={'mode': 'standard', 'max_attempts': 10})
    s3_client = boto3.client("s3", region_name="eu-south-1", endpoint_url="https://s3.eu-south-1.amazonaws.com", config=config)
    # recupero simulazione dal db a partire dall'id_simulazione
    simulazione_selezionata = table_simulazione.objects.get(ID = id_simulazione)
    # recuperiamo dal bucket s3 la key del file csv target
    file_key = recupero_filekey_s3(BUCKET_NAME, s3_client, id_simulazione, simulazione_selezionata.START_TIMESTAMP, simulazione_selezionata.MESE_SIMULAZIONE, recupero_capacita_modificate)
    if recupero_capacita_modificate == 'true':
        filename = f"CapacitaModificatePerCAP_id{id_simulazione}.csv"
    else:
        filename = f"CapacitaPerCAP_id{id_simulazione}.csv"
    if file_key != 'None':
        # generazione presigned_url per permettere all'utente di scaricare il file
        presigned_url = s3_client.generate_presigned_url(
            'get_object',
            Params={
                'Bucket': BUCKET_NAME,
                'Key': file_key,
                "ResponseContentDisposition": f'attachment; filename={filename}', # inseriamo questa riga per cambiare il nome del file quando l'utente effettua il download
                "ResponseContentType": 'text/csv'
            },
            ExpiresIn=300  # seconds
        )
        return JsonResponse({'presigned_url':presigned_url})
    else:
        return JsonResponse({'presigned_url':'None'})

def recupero_filekey_s3(bucket_name, s3_client, id_simulazione, timestamp_esecuzione_simulazione, mese_simulazione, recupero_capacita_modificate):
    """
    Recuperiamo dal bucket s3 la key del file csv target

    Args:
        bucket_name (string): nome del bucket s3 di progetto
        s3_client (botocore.client.S3): connessione ad s3
        id_simulazione (int): identificativo univoco della simulazione sul db
        timestamp_esecuzione_simulazione (datetime): timestamp di esecuzione della simulazione, formato yyyy-MM-dd HH:mm:ss
        mese_simulazione (string): mese di simulazione, formato "yyyy-MM"
        recupero_capacita_modificate (string): ['true'/'false'] che permette di discriminare se fornire all'utente un csv di tutte le capacità per CAP o solamente di quelle modificate

    Returns:
        string: key del file csv recuperato dal bucket; se non trovato ritorna 'None'
    """

    for _ in range(120):  # limite di sicurezza a 120 gg
        prefix = timestamp_esecuzione_simulazione.strftime("%Y/%m/%d/")
        if recupero_capacita_modificate == 'true':
            full_prefix = f'input/{prefix}{mese_simulazione}/dati_extra/cap_capacities/id_{id_simulazione}/unified/modified/'
        else:
            full_prefix = f'input/{prefix}{mese_simulazione}/dati_extra/cap_capacities/id_{id_simulazione}/unified/all/'
        response = s3_client.list_objects_v2(
            Bucket=bucket_name,
            Prefix=full_prefix,
            MaxKeys=1
        )
        # se la cartella esiste, ritorno il file key
        if 'Contents' in response:
            return response['Contents'][0]['Key']
        # altrimenti vado al giorno precedente
        timestamp_esecuzione_simulazione -= timedelta(days=1)
    # se non viene trovata alcuna cartella corrispondente
    return 'None'

def vista_ente_fornitore(request):
    """
    Riceve i dati dal form vista_ente_fornitore (template vista_ente_fornitore.html) e mostra la tabella con i dati filtrati. 
    Le tabelle sono diverse e vengono selezionate in base al valore del campo Ente/Fornitore.  

    """
    lista_mesi = recupero_lista_mesi_simulazione_univoci('vista_ente_fornitore')
    context = {"table_flag":"0",
               "lista_mesi": lista_mesi,
               }

    if request.method == "POST":

        vista = request.POST.get("select_vista")
        data = request.POST.get("select_data")
        anno, mese = data.split("-")

        if vista == "PER ENTE":
            
            table = view_vista_ente.objects.filter(
            DELIVERY_DATE__year=int(anno),
            DELIVERY_DATE__month=int(mese))
            
            tabella_dati = {"dati":table,
                            "recapitista":" "}
        
        elif vista == "PER FORNITORE":
            table = view_vista_fornitore.objects.filter(
            DELIVERY_DATE=data,
            )
            lista_recap = list(table.distinct('UNIFIED_DELIVERY_DRIVER').values_list("UNIFIED_DELIVERY_DRIVER",flat=True))
            tabella_dati = []
            for elements in lista_recap:
                tabella_dati.append({
                    "dati":table.filter(UNIFIED_DELIVERY_DRIVER=elements),
                    "recapitista":elements  })
            

        context = {
            "lista_mesi": lista_mesi,
            "table_flag":"1",
            "mesi_selection":data,
            "vista_selection":vista,
            "tabella_dati":tabella_dati
            }

    return render(request, "vista_ente_fornitore/vista_ente_fornitore.html",context)

@gzip_page # utile per comprimere la risposta
def download_vista_fornitore(request, selectedData):
    
    # creiamo la response con header csv
    response = HttpResponse(content_type='text/csv')

    response['Content-Disposition'] = f'attachment; filename="Vista_completa_per fornitore_{selectedData}.csv"'

    # creiamo il writer csv
    writer = csv.writer(response, delimiter=';')
    # header del csv
    writer.writerow(['DELIVERY_DATE','UNIFIED_DELIVERY_DRIVER','REGIONE','PRODUCT_TYPE','SUM_MONTHLY_ESTIMATE'])
    # recuperiamo i record dal db
    tabella_fornitore =view_vista_fornitore.objects.filter(
            DELIVERY_DATE=selectedData,
            ).values("DELIVERY_DATE","UNIFIED_DELIVERY_DRIVER","REGIONE","PRODUCT_TYPE","SUM_MONTHLY_ESTIMATE")
    
    for record in tabella_fornitore:
        writer.writerow([
            record['DELIVERY_DATE'],
            record['UNIFIED_DELIVERY_DRIVER'],
            record['REGIONE'],
            record['PRODUCT_TYPE'],
            record['SUM_MONTHLY_ESTIMATE'],
        ])
    return response


def calcolo_mese_automatizzata(mesi_in_avanti,cutoff,data_auto):
    # dalle variabili d'ambiente recuperiamo il valore relativo a quanti mesi in avanti vogliamo simulare
    # mesi_in_avanti = int(os.environ["mesi_in_avanti"])
    # datetime now
    #datetime_now = datetime.now(ZoneInfo("Europe/Rome")) + relativedelta(months=mesi_in_avanti)
    datetime_now = data_auto + relativedelta(months=mesi_in_avanti)
    giorno = datetime_now.day
    mese = datetime_now.month
    anno = datetime_now.year
 
    # REQUISITO: dopo il cut-off (impostato tramite parametro modificabile) del mese corrente bisogna processare il mese successivo
 
    if giorno > int(cutoff):
        # aumentiamo il mese di 1
        if mese == 12:
            anno = anno + 1
            mese = 1
        else:
            mese = mese + 1
    # primo giorno del mese
    first = datetime(anno, mese, 1) #2026/08/01
    # giorno della settimana (lunedì=0, ... domenica=6)
    weekday = first.weekday() #sabato
    # calcoliamo quanto manca al primo lunedì
    giorni_fino_lunedi = (7 - weekday) % 7 # 7-5 % 7
    # recuperiamo il primo lunedì
    prima_settimana_da_processare = first + timedelta(days=giorni_fino_lunedi)
    # se il primo lunedì del mese è 1, prendiamo l'8 come prima settimana da processare
    if prima_settimana_da_processare.day == 1:
        prima_settimana_da_processare = prima_settimana_da_processare + timedelta(days=7)
 
    return prima_settimana_da_processare.date()
 
def generazione_eventi_ricorrente(data_inizio,data_fine,giorno_settimana,simul_mean_time,cutoff,mesi_avanti):
    """ Genera eventi ricorrenti per il calendario.
         data_inizio: Data inizio del periodo dei eventi ricorrenti
         data_fine: Data fine del periodo dei eventi ricorrenti
         giorno_settimana: giorno della settimana in cui si vuole generare l'evento ricorrente
         simul_mean_time: durata media della simulazione utilizzata come previsione di durata dell'evento ricorrente"""
   
    eventi_ricorrenti = []
    n_giorni = data_fine - data_inizio
    for giorni in range(0,n_giorni.days):
        data = data_inizio + timedelta(days=giorni)
        mese_automatizzata =  calcolo_mese_automatizzata(mesi_avanti,cutoff,data).strftime('%Y-%m')
        if data.weekday() == giorno_settimana:
            eventi_ricorrenti.append({
                'title': 'Automatizzata ' + str(mese_automatizzata) ,
                'start': data,
                'end': data + simul_mean_time,
                'color': 'rgb(130, 130, 130)',
                'extendedProps': {
                    'id': '-',
                    'stato': 'Schedulata',
                    'descrizione': 'Pianificazione settimanale automatizzata '+str(mese_automatizzata),
                    'mese_simulazione': str(mese_automatizzata),
                    'tipo_capacita': 'Produzione'
                }
            })
    return eventi_ricorrenti
 
def cambio_status_ricorrenti(lista_ricorrenti):
    '''
    Questa funzione modifica lo stato degli eventi ricorrenti in base alla data di fine simulazione.
    Cambia di stato schedulata per In lavorazione se la simulazione è in esecuzione
    '''
    lista_aux = lista_ricorrenti.copy()
    for evento in lista_aux:
        event_day = evento['start'].day
        if event_day == datetime.now().day and (datetime.now() < evento['end'] and datetime.now() > evento['start']) :
            evento['extendedProps']['stato'] = 'In lavorazione'
 
    return lista_aux
 
def del_ricorrenti_passati(lista_ricorrenti):
    '''
    Questa funzione elimina gli eventi ricorrenti che sono già passati
    '''
    oggi = datetime.now()
    return [evento for evento in lista_ricorrenti if evento['end'] > oggi]
 
def get_calendar_data(request):
    '''
    Questa funzione riceve i dati disponibili nella tabella simulazione e li formatta per essere visualizzati nel calendario
    '''
 
    NUMBER_EVENTS = 5 # parametro per calcolo del tempo medio di simulazione --> default ultimi 5 giorni
    STATUS_FALLITA = 'Fallita' # Parametro creato per futuramente sostituire il valore 'Fallita' con un valore di "Fallita"
    ORA_INIZIO_RICORRENTI = '01:00:00'
    ORA_FINE_RICORRENTI = '23:00:00'
    DEFAULT_TEMPO_MEDIO = timedelta(hours=15, minutes=0, seconds=0)
    DATA_INIZIO_RICORRENTI = datetime.strptime(f'2026-06-30 {ORA_INIZIO_RICORRENTI}',  '%Y-%m-%d %H:%M:%S') #inizio della finestra degli eventi ricorrenti
    DATA_FINE_RICORRENTI = datetime.strptime(f'2026-12-31 {ORA_FINE_RICORRENTI}', '%Y-%m-%d %H:%M:%S') #fine della finestra degli eventi ricorrenti
    GIORNO_SETTIMANA = 1
 
 
    events_list = list(table_simulazione.objects.values('ID', 'NOME', 'STATO', 'START_TIMESTAMP','MESE_SIMULAZIONE','END_TIMESTAMP',
                                                        'DESCRIZIONE','TIPO_CAPACITA').order_by('-START_TIMESTAMP'))
   
    last_ids = table_simulazione.objects.filter(END_TIMESTAMP__isnull=False).order_by('-END_TIMESTAMP').values_list('ID', flat=True)[:NUMBER_EVENTS]
 
    media_end_timestamp = table_simulazione.objects.filter(ID__in=list(last_ids)).aggregate(tempo_medio=Avg(F('END_TIMESTAMP') - F('START_TIMESTAMP')))['tempo_medio']
    if media_end_timestamp is None:
        media_end_timestamp = DEFAULT_TEMPO_MEDIO

    # Inizio blocco per formattazione eventi da mostrare nel fullcalendar
    regular_event = []
    for event in events_list:
 
        # Eliminazione eventi in bozza e senza data di fine
        if event['STATO'] in ['Lavorata', STATUS_FALLITA] and event['END_TIMESTAMP'] is None:
            continue
        elif event['STATO'] == 'Bozza':
            continue
 
        # Ancora dentro il loop impostazione colore e tempo di previsione per gli eventi
        elif event['STATO'] in ['Schedulata', 'In lavorazione']:
            data_fine = media_end_timestamp + event['START_TIMESTAMP']
            if event['STATO'] == 'Schedulata':
                background_color = 'rgb(130, 130, 130)'
            else:
                background_color = '#3586bd'
        elif event['STATO'] == STATUS_FALLITA:
            data_fine = event['END_TIMESTAMP']
            background_color = "#f88981"
        else:
            data_fine = event['END_TIMESTAMP']
            background_color = 'rgb(2, 153, 108)'
 
        data_inizio = event['START_TIMESTAMP']
 
 
        # Questo format è richiesto da FullCalendar per la visualizzazione degli eventi
        regular_event.append({
            'title': event['NOME'],
            'start': data_inizio,
            'end': data_fine,
            'color': background_color,
            'extendedProps': {
                'id': event['ID'],
                'stato': event['STATO'],
                'descrizione': event['DESCRIZIONE'],
                'mese_simulazione': event['MESE_SIMULAZIONE'],
                'tipo_capacita': event['TIPO_CAPACITA'],
                'tempoMedio': str(media_end_timestamp).split('.')[0],
            }
        })
 
    # Attenzione qui la seguenza è importante: 1) Generazione eventi ricorrenti 2) cambio stato 3) del eventi ricorrent passati 4)
    eventi_ricorrente = generazione_eventi_ricorrente(data_inizio = DATA_INIZIO_RICORRENTI,
                                                      data_fine = DATA_FINE_RICORRENTI,
                                                      giorno_settimana=GIORNO_SETTIMANA,# Giorno della settimana [0==Lunedi, 1=Martedi....6=Domenica]
                                                      simul_mean_time = media_end_timestamp,
                                                      cutoff = int(CUTOFF),
                                                      mesi_avanti = int(MESI_IN_AVANTI))
    eventi_ricorrente = cambio_status_ricorrenti(eventi_ricorrente)
    eventi_ricorrente = del_ricorrenti_passati(eventi_ricorrente)
    event_formated = regular_event + eventi_ricorrente
   
    return JsonResponse({'event_list': event_formated})


def costruisci_postalizzazioni_salvate(id_simulazione):
    from collections import defaultdict
    record = table_sender_limit_mock.objects.filter(
        SIMULAZIONE_ID=id_simulazione
    ).order_by('PA_ID', 'ID')

    tabella_cap_prov_reg = table_cap_prov_reg.objects.all()

    righe = tabella_cap_prov_reg.values("COD_SIGLA_PROVINCIA","REGIONE").distinct()
    provincia_regione_map = {r["COD_SIGLA_PROVINCIA"]: r["REGIONE"] for r in righe}

    raggruppati = defaultdict(list)

    for r in record:
        geo = r.SUDDIVISIONE_GEOGRAFICA

        if geo == "Italia":
            regione = "Tutte le regioni"
            provincia = "Tutte le province"
        elif geo in tabella_cap_prov_reg.values_list('REGIONE', flat=True).distinct().order_by('REGIONE'):
            regione = geo
            provincia = "Tutte le province"
        else:
            provincia = list(table_cap_prov_reg.objects.filter(COD_SIGLA_PROVINCIA=geo).values_list('PROVINCIA', flat=True).distinct().order_by('PROVINCIA') )
            regione = provincia_regione_map.get(geo, "")

        raggruppati[r.PA_ID].append({
            "regione": regione,
            "provincia": provincia,
            "prodotto": r.PRODUCT_TYPE,
            "quantita": r.MONTHLY_ESTIMATE,
        })

    return [
        {"PA_ID": pa_id, "righe": righe}
        for pa_id, righe in raggruppati.items()
    ]

# ERROR PAGES
def handle_error_400(request, exception):
    return render(request, 'error_pages/error_400.html')
def handle_error_403(request, exception):
    return render(request, 'error_pages/error_403.html')
def handle_error_404(request, exception):
    return render(request, 'error_pages/error_404.html')
def handle_error_500(request, *args, **argv):
    return render(request, "error_pages/error_500.html", status=500)