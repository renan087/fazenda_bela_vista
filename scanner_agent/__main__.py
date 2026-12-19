"""Liga o SiSFarm Scanner: `python -m scanner_agent` (Windows e Mac).

No Mac a linha principal fica com o ImageCaptureCore (ICA) e o servidor roda ao lado; no Windows o servidor é a linha principal.
"""
from __future__ import annotations

import argparse
import logging
import threading

from scanner_agent import VERSION, config
from scanner_agent.pairing import Pairing
from scanner_agent.server import Agent, make_server


def _bind(agent: Agent, port: int | None):
    for candidate in ([port] if port else config.PORTS):
        try:
            return make_server(agent, candidate), candidate
        except OSError:
            continue
    raise SystemExit("Nenhuma porta livre para o SiSFarm Scanner (47920 a 47922). Feche outra cópia aberta.")


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="sisfarm-scanner", description="Agente local de scanner do SiSFarm")
    parser.add_argument("--port", type=int, default=None)
    parser.add_argument("--esquecer", metavar="SITE", help="tira a autorização de um site (ex.: https://sisfarm.com.br)")
    args = parser.parse_args(argv)

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s",
        handlers=[logging.FileHandler(config.data_dir() / "agente.log", encoding="utf-8"), logging.StreamHandler()],
    )
    pairing = Pairing()
    if args.esquecer:
        pairing.forget(args.esquecer.rstrip("/"))
        print(f"Autorização de {args.esquecer} removida.")
        return

    agent = Agent(pairing)
    server, port = _bind(agent, args.port)
    logging.info("SiSFarm Scanner %s no %s, porta %s", VERSION, config.system(), port)

    loop = None
    if config.system() == "mac":
        try:
            from scanner_agent.backends.ica_mac import MainLoop

            loop = MainLoop()
        except ImportError:
            logging.warning("ImageCaptureCore indisponível: no Mac só a rede (eSCL) e a lista de USB")
    if loop is None:
        server.serve_forever()
        return
    threading.Thread(target=server.serve_forever, name="servidor", daemon=True).start()
    try:
        loop.run_forever()
    except KeyboardInterrupt:
        pass
    finally:
        server.shutdown()


if __name__ == "__main__":
    main()
