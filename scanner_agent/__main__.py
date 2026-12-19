"""Liga o SiSFarm Scanner (Windows e Mac).

    python -m scanner_agent              ícone com menu + servidor local (como o programa instalado)
    python -m scanner_agent --sem-icone  só o servidor (desenvolvimento e testes)

Abre uma cópia só: se já houver uma respondendo, esta fecha sem fazer nada.
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import threading
import urllib.request

from scanner_agent import VERSION, config
from scanner_agent.pairing import Pairing
from scanner_agent.server import Agent, make_server


def already_running(ports=config.PORTS) -> bool:
    origin = sorted(config.ALLOWED_ORIGINS)[0]
    for port in ports:
        req = urllib.request.Request(f"http://127.0.0.1:{port}/status", headers={"Origin": origin})
        try:
            with urllib.request.urlopen(req, timeout=1.5) as resp:
                if json.loads(resp.read()).get("app") == "sisfarm-scanner":
                    return True
        except Exception:
            continue
    return False


def _bind(agent: Agent, port: int | None):
    for candidate in ([port] if port else config.PORTS):
        try:
            return make_server(agent, candidate), candidate
        except OSError:
            continue
    raise SystemExit("Nenhuma porta livre para o SiSFarm Scanner (47920 a 47922). Feche outra cópia aberta.")


def _logging() -> None:
    handlers: list[logging.Handler] = [logging.FileHandler(config.data_dir() / "agente.log", encoding="utf-8")]
    if sys.stderr is not None:  # o programa instalado (sem janela) não tem saída de texto
        handlers.append(logging.StreamHandler())
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s", handlers=handlers)


def _ica_loop():
    if config.system() != "mac":
        return None
    try:
        from scanner_agent.backends.ica_mac import MainLoop

        return MainLoop()
    except ImportError:
        logging.warning("ImageCaptureCore indisponível: no Mac só a rede (eSCL) e a lista de USB")
        return None


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="sisfarm-scanner", description="Agente local de scanner do SiSFarm")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--sem-icone", action="store_true", help="só o servidor, sem ícone (desenvolvimento)")
    parser.add_argument("--esquecer", metavar="SITE", help="tira a autorização de um site (ex.: https://sisfarm.com.br)")
    args, _ = parser.parse_known_args(argv)  # o Mac às vezes passa -psn_... ao abrir o programa

    _logging()
    pairing = Pairing()
    if args.esquecer:
        pairing.forget(args.esquecer.rstrip("/"))
        print(f"Autorização de {args.esquecer} removida.")
        return
    if not args.port and already_running():
        logging.info("O SiSFarm Scanner já está aberto; esta cópia fecha.")
        return

    from scanner_agent import autostart

    autostart.first_run_default()
    agent = Agent(pairing)
    server, port = _bind(agent, args.port)
    logging.info("SiSFarm Scanner %s no %s, porta %s", VERSION, config.system(), port)
    loop = _ica_loop()

    def start_server():
        threading.Thread(target=server.serve_forever, name="servidor", daemon=True).start()

    if not args.sem_icone:
        try:
            from scanner_agent.tray import Tray

            Tray(pairing, start_server, ica_loop=loop).run()
            server.shutdown()
            return
        except ImportError:
            logging.warning("Sem biblioteca do ícone (pystray): seguindo só com o servidor")

    if loop is None:
        server.serve_forever()
        return
    start_server()
    try:
        loop.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
