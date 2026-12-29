"""LE MODULE : la ligne de contrôle vers le relais, une ligne par session, le pont vers Home Assistant.

Le déroulé est celui de `Controle.kt` (lot 1) :
1. la ligne de contrôle `wss://<relais>/v1/maison`, avec le jeton de la maison, puis `bonjour` ;
2. à chaque `session`, une seconde ligne `/v1/maison/session/<id>` : le premier message binaire est
   le message 1 de la poignée de main ; la maison demande à son `Autorisation`, répond ;
3. acceptée, la session s'ouvre vers Home Assistant (`url_ha`, le WebSocket de HA) et relaie dans les
   deux sens : un message de HA = un message chiffré ;
4. la ligne de contrôle revient seule si elle tombe : 1 s, puis le double, `attente_max` au plus ;
   REFUSÉE par le relais (17/12), elle attend bien plus longtemps (`prochaine_attente`) : le relais accepte
   la WebSocket puis la ferme avec un code (4401 jeton inconnu, 4426 version, 4429 trop de connexions).
   Avant, le module prenait ce refus pour une ligne « ouverte » et repartait à 1 s, sans fin (~20 essais
   par minute au relais des clients, d'un module au jeton mort). « Connecté » n'est vrai qu'une fois la
   ligne TENUE (`delai_connecte`) ou un premier message du relais reçu : le refus arrive après l'ouverture.
   MAISON RETIRÉE (18/12) : quand le relais dit `fin` « maison retirée » (le cloud est certain : maison
   effacée, module retiré, plus aucun membre), le module S'ARRÊTE pour de bon et le dit (`probleme`, sur
   l'entité) ; il ne repart qu'avec une réinscription (nouveaux réglages) ou un redémarrage.

LA SESSION WEB (15/11, « tout doit marcher dehors ») : l'historique, les caméras, l'écriture des
scènes passent par l'API web de HA, pas par sa WebSocket. Le téléphone ouvre pour cela une session
à part, qu'il reconnaît à son PREMIER message, de genre `WEB` (`web.py`) :
- la WebSocket de HA, ouverte comme toujours à l'ouverture de la session (le téléphone de la liaison
  attend `auth_required` avant de parler, les anciennes apps aussi), est alors quittée sans avoir
  rien reçu du téléphone ; si HA ne répond pas, le module attend `DELAI_PREMIER_WEB` le premier
  message avant de fermer sur « ha injoignable » ;
- la session ne porte plus que des appels web, plusieurs à la fois (`MAX_APPELS_WEB` au plus),
  chacun par son numéro : une requête → une tête, des morceaux de 32 Ko (un flux MJPEG en est une
  suite sans fin), une fin — ou une erreur, qui ne dit que le nom de la faute. Un abandon coupe
  l'appel, et sa connexion à HA ; la session fermée les coupe tous ;
- seulement vers HA : le même hôte et le même port que sa WebSocket, sous `/api/` ou `/auth/`, en
  GET, POST ou DELETE, sans redirection suivie, avec trois en-têtes au plus (`web.py`) ;
- un appel web après un message pour HA, ou un message pour HA dans une session web, ferme la session.

LA SESSION MATTER (07/12) : la liaison Matter du téléphone passe par Lia Cloud quand il est dehors. Le
téléphone l'ouvre par un PREMIER message de genre `MATTER`, vide (le serveur Matter parle le premier) :
- la WebSocket de HA est quittée comme pour une session web ; le module ouvre la sienne vers le serveur
  Matter de la maison (`url_matter` : le module Matter de HA OS, ou celui que l'intégration Matter de HA
  utilise), jamais une adresse donnée par le téléphone ;
- ensuite, chaque message `MATTER` est un message texte du serveur, dans un sens ou dans l'autre ;
- sans serveur Matter connu, la session ferme sur « matter absent » ; serveur muet : « matter injoignable ».

LA SESSION DU RELAIS VIDÉO (07/12) : dehors, le direct d'une caméra (WebRTC) ne passe pas en direct. Le téléphone
ouvre une session par un PREMIER message de genre `TURN`, le JSON `{"v":1,"utilisateur":…,"secret":…}` (les
identifiants qu'il a donnés à son lecteur vidéo) ; ensuite, chaque message `TURN` porte des octets du flux TURN sur
TCP du lecteur, que le relais TURN de la maison (`turn.py`) sert. Ses pairs ne sont que des adresses du réseau de
la maison (la caméra) : jamais Internet.

Le module ne mène qu'à `url_ha` et `url_matter`, et ne relaie la vidéo qu'entre le téléphone et le réseau de la
maison : jamais vers Internet. Il ne garde aucune clé
de Home Assistant : c'est l'app qui envoie la sienne, dans la session. Il ne journalise jamais le
contenu d'une session, seulement ce qui s'y passe (ouverte, refusée, fermée ; pour un appel web :
ouvert, son code, fermé — jamais le chemin, les en-têtes ni le contenu).
"""
import asyncio
import json
import logging
from typing import Callable, Dict, Optional, Set, Union

import aiohttp
from aiohttp import WSMsgType
from yarl import URL

from . import controle, turn, web
from .autorisation import Autorisation, ToutAccepter
from .cles import PaireDeCles
from .poignee import PoigneeMaison, Premier
from .protocole import MAX_MESSAGE, Genre
from .session import AuModule, Matter, Message, Session, Turn, Web

JOURNAL = logging.getLogger("lia_relais")

# Une trame tient en 65 535 octets ; un peu de marge pour l'enveloppe du WebSocket.
TAILLE_MAX_TRAME = 65535 + 64

# HA injoignable : le temps laissé au téléphone pour dire qu'il ouvre une session web.
DELAI_PREMIER_WEB = 1.0
# Les appels web d'une session, à la fois.
MAX_APPELS_WEB = 16
# Pas de limite totale (un flux de caméra dure) ; 10 s pour joindre HA, 60 s sans un octet.
DELAIS_WEB = aiohttp.ClientTimeout(total=None, sock_connect=10, sock_read=60)
# Le serveur Matter : 10 s pour le joindre.
DELAI_MATTER = 10.0

# LES ATTENTES APRÈS UN REFUS DU RELAIS (17/12). Un jeton refusé ne redevient bon que par une
# réinscription, qui RELANCE le module (add-on redémarré, intégration rechargée) : l'attente repart alors
# de zéro ; inutile de frapper entre-temps. Une version refusée attend la mise à jour du module.
ATTENTE_REFUS = 60.0
ATTENTE_REFUS_MAX = 30 * 60.0
ATTENTE_VERSION = 6 * 3600.0
# Une ligne tenue si longtemps était une vraie ligne : sa coupure repart à 1 s, comme avant la 0.4.3.
# 2 s, pas 60 (banc du 18/12) : à 60 s, une maison coupée plusieurs fois de suite (relais redémarré, réseau
# qui flanche) revenait de plus en plus lentement (0,9 puis 1,6, 3,7, 7,8, 15,5 s). Un refus ou une ligne
# fermée tout de suite (1013 cloud indisponible) tombe en quelques millisecondes : il double toujours.
DUREE_STABLE = 2.0
# Le relais juge le jeton après l'ouverture (et demande au cloud, 5 s au plus) : « connecté » après ce délai.
DELAI_CONNECTE = 8.0
# Les codes de fermeture qui disent un REFUS (pas une coupure).
REFUS = (controle.NON_AUTORISE, controle.MAISON_INCONNUE, controle.TROP_DE_DEMANDES)


def prochaine_attente(code: Optional[int], duree: float, precedente: Optional[float], *,
                      attente_max: float, attente_refus: float = ATTENTE_REFUS,
                      attente_refus_max: float = ATTENTE_REFUS_MAX, attente_version: float = ATTENTE_VERSION,
                      duree_stable: float = DUREE_STABLE) -> float:
    """L'attente avant le prochain essai, d'après la façon dont la ligne s'est fermée.

    `code` : le code de fermeture (None : pas de ligne, réseau) ; `duree` : combien de temps elle a tenu ;
    `precedente` : l'attente du tour d'avant (None : premier essai, ou après une vraie ligne).
    """
    if code == controle.VERSION_REFUSEE:
        return attente_version
    if code in REFUS:
        if precedente is None or precedente < attente_refus:
            return attente_refus
        return min(precedente * 2, attente_refus_max)
    if precedente is None or duree >= duree_stable:
        return min(1.0, attente_max)
    return min(precedente * 2, attente_max)


# Ce que l'entité dit d'une maison retirée (18/12) : lu par une personne, dans HA.
PROBLEME_MAISON_RETIREE = "Maison retirée de Lia : réinscrivez-la depuis l'app"


class Module:
    def __init__(self, *, relais: str, jeton: str, url_ha: str, cle: PaireDeCles,
                 autorisation: Autorisation = ToutAccepter(), attente_max: float = 60.0,
                 delai_poignee: float = 30.0, verifier_tls_ha: bool = True,
                 url_matter: Union[None, str, Callable[[], Optional[str]]] = None,
                 attente_refus: float = ATTENTE_REFUS, attente_refus_max: float = ATTENTE_REFUS_MAX,
                 attente_version: float = ATTENTE_VERSION, duree_stable: float = DUREE_STABLE,
                 delai_connecte: float = DELAI_CONNECTE):
        # `verifier_tls_ha` : à False seulement quand HA sert en https sur 127.0.0.1 (lot 6) — son
        # certificat porte son nom de dehors, pas 127.0.0.1 ; la ligne ne quitte pas la machine.
        self._ssl_ha = None if verifier_tls_ha else False
        self._relais = relais.rstrip("/")
        self._jeton = jeton
        self._url_ha = url_ha
        # Le relais vidéo (07/12) : remplaçable par les tests (des pairs sur la boucle locale).
        self._fabrique_turn = turn.ServeurTurn
        # Le serveur Matter de la maison (07/12) : une adresse, ou une fonction relue à chaque session (l'intégration
        # Matter de HA peut naître après le module) ; None : pas de session Matter.
        self._url_matter = url_matter
        self._cle = cle
        self._autorisation = autorisation
        self._attente_max = attente_max
        self._attentes = dict(attente_refus=attente_refus, attente_refus_max=attente_refus_max,
                              attente_version=attente_version, duree_stable=duree_stable)
        self._delai_connecte = delai_connecte
        self._delai_poignee = delai_poignee
        self._connecte = False
        self._retiree = False
        self._arret = asyncio.Event()
        self._sessions: Set[asyncio.Task] = set()
        self._http: Optional[aiohttp.ClientSession] = None
        self._ws_controle: Optional[aiohttp.ClientWebSocketResponse] = None

    @property
    def connecte(self) -> bool:
        """La ligne de contrôle est ouverte."""
        return self._connecte

    @property
    def probleme(self) -> Optional[str]:
        """Ce qui arrête le module, en mots d'humain, pour l'entité de HA ; None s'il tourne."""
        return PROBLEME_MAISON_RETIREE if self._retiree else None

    @property
    def cle_publique(self) -> bytes:
        """La clé publique de la maison : à montrer chez HA, pour que l'app l'épingle (jamais la privée)."""
        return self._cle.publique

    def _entetes(self):
        return {"Authorization": "Bearer " + self._jeton}

    async def tourner(self) -> None:
        """Tient la ligne de contrôle, jusqu'à `arreter`."""
        # Aucun cookie gardé : un cookie posé par HA pour un téléphone ne doit jamais partir avec
        # l'appel d'un autre.
        self._http = aiohttp.ClientSession(cookie_jar=aiohttp.DummyCookieJar())
        attente: Optional[float] = None
        boucle = asyncio.get_running_loop()
        try:
            while not self._arret.is_set():
                code: Optional[int] = None
                debut = boucle.time()
                try:
                    code = await self._ligne_de_controle()
                except asyncio.CancelledError:
                    raise
                except aiohttp.WSServerHandshakeError as e:  # un refus en HTTP, avant la WebSocket
                    code = controle.NON_AUTORISE if e.status in (401, 403) else None
                    JOURNAL.warning("ligne de contrôle refusée : HTTP %s", e.status)
                except Exception as e:  # le réseau tombe : on réessaie, sans planter
                    JOURNAL.warning("ligne de contrôle fermée : %s", type(e).__name__)
                self._connecte = False
                if self._arret.is_set():
                    break
                if self._retiree:
                    JOURNAL.warning("maison retirée de Lia : le module s'arrête ; réinscrivez la maison depuis l'app")
                    break
                attente = prochaine_attente(code, boucle.time() - debut, attente, attente_max=self._attente_max,
                                            **self._attentes)
                if code in REFUS or code == controle.VERSION_REFUSEE:
                    JOURNAL.warning("le relais refuse la ligne (%s) : prochain essai dans %.0f s", code, attente)
                try:
                    await asyncio.wait_for(self._arret.wait(), timeout=attente)
                except asyncio.TimeoutError:
                    pass
        finally:
            self._connecte = False
            for t in list(self._sessions):
                t.cancel()
            await asyncio.gather(*self._sessions, return_exceptions=True)
            await self._http.close()

    async def arreter(self) -> None:
        self._arret.set()
        if self._ws_controle is not None:
            await self._ws_controle.close()

    async def _ligne_de_controle(self) -> Optional[int]:
        """Tient la ligne de contrôle ; rend son code de fermeture (None s'il n'y en a pas)."""
        async with self._http.ws_connect(self._relais + controle.CHEMIN_MAISON, headers=self._entetes(),
                                         heartbeat=controle.PING_SECONDES, max_msg_size=64 * 1024) as ws:
            self._ws_controle = ws
            await ws.send_str(controle.encoder(controle.Bonjour()))
            JOURNAL.info("ligne de contrôle ouverte")
            # Le relais refuse APRÈS l'ouverture : « connecté » seulement une fois la ligne tenue.
            tenue = asyncio.create_task(self._tenir(ws))
            try:
                fin = await self._lire_le_relais(ws)
            finally:
                tenue.cancel()
            # Un `fin` précède la fermeture en 4401 : c'est un refus, même si on raccroche avant de la lire.
            return controle.NON_AUTORISE if fin else ws.close_code

    async def _tenir(self, ws) -> None:
        await asyncio.sleep(self._delai_connecte)
        if not ws.closed:
            self._connecte = True

    async def _lire_le_relais(self, ws) -> bool:
        """Lit la ligne de contrôle ; vrai si le relais l'a fermée par un `fin` (jeton retiré, compte inactif)."""
        async for msg in ws:
            if msg.type != WSMsgType.TEXT:
                break
            m = controle.lire(msg.data)
            if isinstance(m, controle.DemandeDeSession):
                # Une demande du relais : il a accepté la ligne.
                self._connecte = True
                t = asyncio.create_task(self._session(m.id))
                self._sessions.add(t)
                t.add_done_callback(self._sessions.discard)
            elif isinstance(m, controle.Fin):
                JOURNAL.info("le relais ferme la ligne : %s", m.raison)
                self._connecte = False
                self._retiree = m.raison == controle.RAISON_MAISON_RETIREE
                return True
        return False

    async def _session(self, id_session: str) -> None:
        try:
            async with self._http.ws_connect(self._relais + controle.chemin_session(id_session),
                                             headers=self._entetes(), heartbeat=controle.PING_SECONDES,
                                             max_msg_size=TAILLE_MAX_TRAME) as ws:
                try:
                    msg = await asyncio.wait_for(ws.receive(), self._delai_poignee)
                except asyncio.TimeoutError:
                    JOURNAL.info("session %s : poignée de main trop lente", id_session)
                    return
                if msg.type != WSMsgType.BINARY:
                    return
                poignee = PoigneeMaison(self._cle)
                premier = poignee.lire_premier(msg.data)
                if premier is None:
                    JOURNAL.info("session %s : poignée de main refusée (rien ne s'accorde)", id_session)
                    return
                statut = await self._autorisation.decider(premier)
                message_2, session = poignee.repondre(statut)
                await ws.send_bytes(message_2)
                if session is None:
                    JOURNAL.info("session %s : téléphone refusé (%s)", id_session, statut.value)
                    return
                JOURNAL.info("session %s ouverte", id_session)
                await self._relayer(ws, session, premier, id_session)
                JOURNAL.info("session %s fermée", id_session)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            JOURNAL.warning("session %s : %s", id_session, type(e).__name__)

    async def _relayer(self, ws, session: Session, premier: Premier, id_session: str = "?") -> None:
        verrou = asyncio.Lock()

        async def _envoi(genre: Genre, octets: bytes) -> None:
            # Les trames d'un message partent d'un bloc : deux messages ne s'entremêlent jamais,
            # sinon les compteurs arriveraient dans le désordre et la session tomberait.
            async with verrou:
                for trame in session.chiffrer(genre, octets):
                    await ws.send_bytes(trame)

        async def envoyer(genre: Genre, octets: bytes) -> None:
            # Protégé de l'annulation (un appel web abandonné) : une trame chiffrée mais pas partie
            # ferait sauter le compteur, et la session avec. Le message commencé finit de partir.
            envoi = asyncio.ensure_future(_envoi(genre, octets))
            envoi.add_done_callback(lambda f: f.cancelled() or f.exception())
            await asyncio.shield(envoi)

        try:
            options = {} if self._ssl_ha is None else {"ssl": self._ssl_ha}
            ha = await self._http.ws_connect(self._url_ha, max_msg_size=MAX_MESSAGE, **options)
        except (aiohttp.ClientError, OSError, asyncio.TimeoutError):
            # HA ne répond pas : une session web l'apprendra appel par appel ; une session de
            # liaison, d'un coup.
            try:
                r = await asyncio.wait_for(self._premier(ws, session, premier, envoyer), DELAI_PREMIER_WEB)
            except asyncio.TimeoutError:
                r = None
            if isinstance(r, Web):
                await self._session_web(ws, session, premier, envoyer, r, id_session)
            elif isinstance(r, Matter):
                await self._session_matter(ws, session, premier, envoyer, id_session)
            elif isinstance(r, Turn):
                await self._session_turn(ws, session, envoyer, r, id_session)
            else:
                await envoyer(Genre.FERMETURE, "ha injoignable".encode())
            return

        bascule = []  # le premier message du téléphone, s'il ouvre une session web

        async def vers_ha() -> None:
            transmis = False
            async for msg in ws:
                if msg.type != WSMsgType.BINARY:
                    return
                r = session.lire(msg.data)
                if r is None:
                    continue
                if isinstance(r, Message):
                    try:
                        texte = r.octets.decode("utf-8")
                    except UnicodeDecodeError:
                        await envoyer(Genre.FERMETURE, "message illisible".encode())
                        return
                    transmis = True
                    await ha.send_str(texte)
                elif isinstance(r, AuModule):
                    reponse = await self._autorisation.au_module(premier, r.octets)
                    if reponse is not None:
                        await envoyer(Genre.AU_MODULE, reponse)
                elif isinstance(r, (Web, Matter, Turn)) and not transmis:
                    bascule.append(r)  # session web ou Matter : HA n'a rien reçu du téléphone, on la quitte
                    return
                else:  # Fermeture, trame Invalide, ou un appel web après la liaison : on ferme.
                    return

        async def depuis_ha() -> None:
            async for msg in ha:
                if msg.type == WSMsgType.TEXT:
                    await envoyer(Genre.FIN, msg.data.encode())
                elif msg.type == WSMsgType.BINARY:
                    await envoyer(Genre.FIN, msg.data)
                else:
                    break
            await envoyer(Genre.FERMETURE, "ha fermé".encode())

        async with ha:
            taches = {asyncio.create_task(vers_ha()), asyncio.create_task(depuis_ha())}
            try:
                await asyncio.wait(taches, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for t in taches:
                    t.cancel()
                await asyncio.gather(*taches, return_exceptions=True)
        if bascule and isinstance(bascule[0], Matter):
            await self._session_matter(ws, session, premier, envoyer, id_session)
        elif bascule and isinstance(bascule[0], Turn):
            await self._session_turn(ws, session, envoyer, bascule[0], id_session)
        elif bascule:
            await self._session_web(ws, session, premier, envoyer, bascule[0], id_session)

    async def _prochain(self, ws, session: Session):
        """Le prochain message complet du téléphone ; None si la ligne se ferme."""
        while True:
            msg = await ws.receive()
            if msg.type != WSMsgType.BINARY:
                return None
            r = session.lire(msg.data)
            if r is not None:
                return r

    async def _premier(self, ws, session: Session, premier: Premier, envoyer):
        """Le premier message du téléphone hors « au module » (ceux-là reçoivent leur réponse)."""
        while True:
            r = await self._prochain(ws, session)
            if not isinstance(r, AuModule):
                return r
            reponse = await self._autorisation.au_module(premier, r.octets)
            if reponse is not None:
                await envoyer(Genre.AU_MODULE, reponse)

    async def _session_matter(self, ws, session: Session, premier: Premier, envoyer, id_session: str) -> None:
        """Une session Matter : le serveur Matter de la maison, relayé message par message (07/12)."""
        url = self._url_matter() if callable(self._url_matter) else self._url_matter
        if not url:
            JOURNAL.info("session %s : pas de serveur Matter", id_session)
            await envoyer(Genre.FERMETURE, "matter absent".encode())
            return
        try:
            matter = await asyncio.wait_for(self._http.ws_connect(url, max_msg_size=MAX_MESSAGE), DELAI_MATTER)
        except (aiohttp.ClientError, OSError, asyncio.TimeoutError):
            JOURNAL.info("session %s : serveur Matter injoignable", id_session)
            await envoyer(Genre.FERMETURE, "matter injoignable".encode())
            return
        JOURNAL.info("session %s : session Matter ouverte", id_session)

        async def vers_matter() -> None:
            while True:
                r = await self._prochain(ws, session)
                if isinstance(r, Matter):
                    if not r.octets:
                        continue  # une ouverture de plus : rien pour le serveur
                    try:
                        await matter.send_str(r.octets.decode("utf-8"))
                    except UnicodeDecodeError:
                        await envoyer(Genre.FERMETURE, "message illisible".encode())
                        return
                elif isinstance(r, AuModule):
                    reponse = await self._autorisation.au_module(premier, r.octets)
                    if reponse is not None:
                        await envoyer(Genre.AU_MODULE, reponse)
                else:  # Fermeture, trame Invalide, un message d'un autre genre, ou la ligne tombée : on ferme.
                    return

        async def depuis_matter() -> None:
            async for msg in matter:
                if msg.type == WSMsgType.TEXT:
                    await envoyer(Genre.MATTER, msg.data.encode())
                elif msg.type == WSMsgType.BINARY:
                    await envoyer(Genre.MATTER, msg.data)
                else:
                    break
            await envoyer(Genre.FERMETURE, "matter fermé".encode())

        async with matter:
            taches = {asyncio.create_task(vers_matter()), asyncio.create_task(depuis_matter())}
            try:
                await asyncio.wait(taches, return_when=asyncio.FIRST_COMPLETED)
            finally:
                for t in taches:
                    t.cancel()
                await asyncio.gather(*taches, return_exceptions=True)
        JOURNAL.info("session %s : session Matter fermée", id_session)

    async def _session_turn(self, ws, session: Session, envoyer, ouverture: Turn, id_session: str) -> None:
        """Le relais vidéo de la maison pour le lecteur du téléphone (07/12), jusqu'à la fermeture."""
        try:
            o = json.loads(ouverture.octets.decode("utf-8"))
            utilisateur, secret = o["utilisateur"], o["secret"]
            if not (isinstance(utilisateur, str) and isinstance(secret, str) and utilisateur and len(secret) >= 16):
                raise ValueError("identifiants")
        except (ValueError, KeyError, TypeError, UnicodeDecodeError):
            await envoyer(Genre.FERMETURE, "ouverture illisible".encode())
            return
        JOURNAL.info("session %s : relais vidéo ouvert", id_session)

        async def vers_le_telephone(octets: bytes) -> None:
            await envoyer(Genre.TURN, octets)

        relais = self._fabrique_turn(utilisateur, secret, vers_le_telephone)
        retour = asyncio.create_task(relais.vers_le_telephone())
        try:
            while True:
                r = await self._prochain(ws, session)
                if not isinstance(r, Turn):
                    return  # Fermeture, trame Invalide, un autre genre, ou la ligne tombée : on ferme.
                await relais.recevoir(r.octets)
        finally:
            retour.cancel()
            await asyncio.gather(retour, return_exceptions=True)
            relais.fermer()
            JOURNAL.info("session %s : relais vidéo fermé", id_session)

    async def _session_web(self, ws, session: Session, premier: Premier, envoyer, r, id_session: str) -> None:
        """Une session d'appels web : plusieurs à la fois, chacun par son numéro, jusqu'à la fermeture."""
        base = web.base_http(self._url_ha)
        hote = URL(base)
        options = {} if self._ssl_ha is None else {"ssl": self._ssl_ha}
        appels: Dict[int, asyncio.Task] = {}

        async def trame(t) -> None:
            await envoyer(Genre.WEB, web.encoder(t))

        async def appel(n: int, methode: str, url: URL, entetes, corps: bytes) -> None:
            JOURNAL.info("session %s : appel web ouvert", id_session)
            try:
                async with self._http.request(methode, url, headers=entetes, data=corps or None,
                                              allow_redirects=False, timeout=DELAIS_WEB, **options) as rep:
                    JOURNAL.info("session %s : appel web %d", id_session, rep.status)
                    await trame(web.Tete(n, rep.status, web.entetes_reponse(rep.headers)))
                    async for morceau in rep.content.iter_chunked(web.TAILLE_MORCEAU):
                        await trame(web.Morceau(n, morceau))
                await trame(web.Fin(n))
            except asyncio.CancelledError:
                raise
            except Exception as e:  # jamais le chemin ni le contenu : le nom de la faute seul
                await trame(web.Erreur(n, type(e).__name__))
            finally:
                if appels.get(n) is asyncio.current_task():
                    del appels[n]
                JOURNAL.info("session %s : appel web fermé", id_session)

        async def demander(t: web.Requete) -> None:
            n = t.numero
            if len(appels) >= MAX_APPELS_WEB:
                await trame(web.Erreur(n, "trop d'appels"))
                return
            methode = web.methode_permise(t.methode)
            url = URL(base + t.chemin, encoded=True) if web.chemin_permis(t.chemin) else None
            if n in appels or methode is None or url is None or (url.host, url.port) != (hote.host, hote.port):
                await trame(web.Erreur(n, "refusé"))
                return
            appels[n] = asyncio.create_task(appel(n, methode, url, web.entetes_demande(t.entetes), t.corps))

        try:
            while True:
                if isinstance(r, Web):
                    t = web.lire(r.octets)
                    if isinstance(t, web.Requete):
                        await demander(t)
                    elif isinstance(t, web.Abandon):
                        tache = appels.pop(t.numero, None)
                        if tache is not None:
                            tache.cancel()
                    # Une trame illisible ou d'un autre type est ignorée : la session continue.
                elif isinstance(r, AuModule):
                    reponse = await self._autorisation.au_module(premier, r.octets)
                    if reponse is not None:
                        await envoyer(Genre.AU_MODULE, reponse)
                else:  # Fermeture, trame Invalide, un message pour HA, ou la ligne tombée : on ferme.
                    return
                r = await self._prochain(ws, session)
        finally:
            for tache in appels.values():
                tache.cancel()
            await asyncio.gather(*appels.values(), return_exceptions=True)
