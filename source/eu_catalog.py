"""Catálogo geográfico y de raíles de pago para la europeización del dataset.

Las cuotas por país son objetivos de reparto de cuentas; el reparto real sale de las comunidades
del grafo de transacciones (ver europeanize.py) y se publica en validation/europeanization_report.json.
Plantillas de código postal: '#' dígito aleatorio, '@' letra mayúscula aleatoria.
"""

EU_EEA = {
    "AT", "BE", "BG", "HR", "CY", "CZ", "DK", "EE", "FI", "FR", "DE", "GR", "HU", "IE", "IT", "LV", "LT",
    "LU", "MT", "NL", "PL", "PT", "RO", "SK", "SI", "ES", "SE", "IS", "LI", "NO",
}

# country -> (iban_bban_length or None if the country does not use IBAN, cities)
# cities: (name, region, postcode_template, weight)
COUNTRIES = {
    "ES": (20, [
        ("Madrid", "Comunidad de Madrid", "28###", 30), ("Barcelona", "Cataluña", "08###", 25),
        ("Valencia", "Comunidad Valenciana", "46###", 15), ("Sevilla", "Andalucía", "41###", 12),
        ("Bilbao", "País Vasco", "48###", 8), ("Other", "Other", "#####", 10),
    ]),
    "FR": (23, [
        ("Paris", "Île-de-France", "75###", 35), ("Lyon", "Auvergne-Rhône-Alpes", "69###", 18),
        ("Marseille", "Provence-Alpes-Côte d'Azur", "13###", 15), ("Toulouse", "Occitanie", "31###", 12),
        ("Lille", "Hauts-de-France", "59###", 10), ("Other", "Other", "#####", 10),
    ]),
    "DE": (18, [
        ("Berlin", "Berlin", "10###", 25), ("Hamburg", "Hamburg", "20###", 18), ("München", "Bayern", "80###", 20),
        ("Köln", "Nordrhein-Westfalen", "50###", 15), ("Frankfurt am Main", "Hessen", "60###", 12),
        ("Other", "Other", "#####", 10),
    ]),
    "IT": (23, [
        ("Roma", "Lazio", "001##", 30), ("Milano", "Lombardia", "201##", 28), ("Napoli", "Campania", "801##", 14),
        ("Torino", "Piemonte", "101##", 10), ("Bologna", "Emilia-Romagna", "401##", 8), ("Other", "Other", "#####", 10),
    ]),
    "PT": (21, [
        ("Lisboa", "Área Metropolitana de Lisboa", "1###-###", 40), ("Porto", "Norte", "4###-###", 30),
        ("Braga", "Norte", "47##-###", 8), ("Coimbra", "Centro", "30##-###", 7), ("Faro", "Algarve", "80##-###", 5),
        ("Other", "Other", "####-###", 10),
    ]),
    "NL": (14, [
        ("Amsterdam", "Noord-Holland", "10## @@", 35), ("Rotterdam", "Zuid-Holland", "30## @@", 25),
        ("Den Haag", "Zuid-Holland", "25## @@", 15), ("Utrecht", "Utrecht", "35## @@", 10),
        ("Eindhoven", "Noord-Brabant", "56## @@", 5), ("Other", "Other", "#### @@", 10),
    ]),
    "BE": (12, [
        ("Bruxelles", "Région de Bruxelles-Capitale", "1###", 40), ("Antwerpen", "Vlaanderen", "2###", 25),
        ("Gent", "Vlaanderen", "9###", 12), ("Liège", "Wallonie", "4###", 8), ("Charleroi", "Wallonie", "6###", 5),
        ("Other", "Other", "####", 10),
    ]),
    "IE": (18, [
        ("Dublin", "Leinster", "D## @#@#", 60), ("Cork", "Munster", "T12 @#@#", 15), ("Limerick", "Munster", "V94 @#@#", 8),
        ("Galway", "Connacht", "H91 @#@#", 7), ("Waterford", "Munster", "X91 @#@#", 4), ("Other", "Other", "@## @#@#", 6),
    ]),
    "AT": (16, [
        ("Wien", "Wien", "1###", 55), ("Graz", "Steiermark", "80##", 12), ("Linz", "Oberösterreich", "40##", 10),
        ("Salzburg", "Salzburg", "50##", 8), ("Innsbruck", "Tirol", "60##", 7), ("Other", "Other", "####", 8),
    ]),
    # Third countries without high-risk designation
    "GB": (18, [
        ("London", "England", "@@# #@@", 60), ("Manchester", "England", "M# #@@", 12), ("Birmingham", "England", "B# #@@", 10),
        ("Edinburgh", "Scotland", "EH# #@@", 10), ("Glasgow", "Scotland", "G# #@@", 8),
    ]),
    "CH": (17, [
        ("Zürich", "Zürich", "80##", 40), ("Genève", "Genève", "12##", 25), ("Basel", "Basel-Stadt", "40##", 15),
        ("Bern", "Bern", "30##", 12), ("Lausanne", "Vaud", "10##", 8),
    ]),
    "US": (None, [
        ("New York", "New York", "100##", 35), ("Miami", "Florida", "331##", 25), ("Los Angeles", "California", "900##", 20),
        ("Chicago", "Illinois", "606##", 12), ("Houston", "Texas", "770##", 8),
    ]),
    "MA": (24, [
        ("Casablanca", "Casablanca-Settat", "20###", 45), ("Rabat", "Rabat-Salé-Kénitra", "10###", 20),
        ("Marrakech", "Marrakech-Safi", "40###", 15), ("Tanger", "Tanger-Tétouan-Al Hoceïma", "90###", 12),
        ("Fès", "Fès-Meknès", "30###", 8),
    ]),
    "TR": (22, [
        ("Istanbul", "Marmara", "34###", 50), ("Ankara", "İç Anadolu", "06###", 20), ("Izmir", "Ege", "35###", 15),
        ("Bursa", "Marmara", "16###", 8), ("Antalya", "Akdeniz", "07###", 7),
    ]),
    # Third countries on the EU high-risk list (see reference/high_risk_third_countries.txt)
    "MC": (23, [("Monaco", "Monaco", "980##", 100)]),
    "VE": (None, [
        ("Caracas", "Distrito Capital", "10##", 50), ("Maracaibo", "Zulia", "40##", 20), ("Valencia", "Carabobo", "20##", 15),
        ("Barquisimeto", "Lara", "30##", 10), ("Maracay", "Aragua", "21##", 5),
    ]),
    "NG": (None, [
        ("Lagos", "Lagos", "10####", 50), ("Abuja", "FCT", "90####", 20), ("Kano", "Kano", "70####", 12),
        ("Ibadan", "Oyo", "20####", 10), ("Port Harcourt", "Rivers", "50####", 8),
    ]),
    "LB": (24, [
        ("Beirut", "Beirut", "11## ####", 60), ("Tripoli", "North", "13## ####", 15), ("Sidon", "South", "16## ####", 10),
        ("Zahlé", "Beqaa", "18## ####", 8), ("Jounieh", "Mount Lebanon", "12## ####", 7),
    ]),
    "VN": (None, [
        ("Ho Chi Minh City", "Southeast", "7####", 45), ("Hanoi", "Red River Delta", "1####", 35),
        ("Da Nang", "South Central Coast", "55####", 10), ("Hai Phong", "Red River Delta", "18####", 5),
        ("Can Tho", "Mekong Delta", "94####", 5),
    ]),
    "ZA": (None, [
        ("Johannesburg", "Gauteng", "2###", 40), ("Cape Town", "Western Cape", "8###", 25), ("Durban", "KwaZulu-Natal", "4###", 15),
        ("Pretoria", "Gauteng", "0###", 12), ("Gqeberha", "Eastern Cape", "6###", 8),
    ]),
}

# Target share of accounts per group. EU shares are relative within the EU block.
EU_TARGET_SHARES = {"ES": 0.22, "FR": 0.18, "DE": 0.18, "IT": 0.14, "PT": 0.08, "NL": 0.08, "BE": 0.05, "IE": 0.04, "AT": 0.03}
THIRD_COUNTRY_SHARE = 0.04          # accounts in third countries not on the high-risk list
HIGH_RISK_SHARE = 0.02              # accounts in third countries on the high-risk list
THIRD_COUNTRIES = ["GB", "CH", "US", "MA", "TR"]
HIGH_RISK_COUNTRIES = ["MC", "VE", "NG", "LB", "VN", "ZA"]

# Australian payment rails -> European equivalents
TYPE_MAP = {
    "TRANSFER": "SEPA_CT",          # credit transfer
    "OSKO": "SEPA_INST",            # instant payment overlay
    "NPP": "SEPA_INST",             # instant payment rail
    "BPAY": "SEPA_DD",              # bill payment -> direct debit
    "EFTPOS": "CARD_POS",           # card present at point of sale
    "DEBIT": "CARD_DEBIT",          # card debit (online / recurring)
    "CASH_OUT": "CASH_WITHDRAWAL",
    "PAYMENT": "PAYMENT",
}

PAYMENT_METHOD_MAP = {
    "BSB_Account": "IBAN",
    "PayID": "PROXY",               # alias-based payment (phone / e-mail), e.g. Bizum, MB WAY
    "CardNumber": "CARD",
}

CURRENCY = "EUR"
