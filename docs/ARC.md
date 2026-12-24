mini-speedtest/
├── pyproject.toml                  # Python 3.12+ (tek ortak venv uyumlu)
├── README.md
├── configs/
│   ├── local.json
│   └── lab_two_host.json
├── docs/
│   ├── protocol.md
│   └── report.pdf
├── src/
│   └── speedtest/
│       ├── protocol/             # Wire framing, codec, mesaj tipleri, validation
│       │   ├── codec.py          # JSON/binary encode-decode + length-prefix framing
│       │   ├── messages.py       # Dataclass/TypedDict şemaları
│       │   └── udp_packet.py     # Pack/unpack (session_id, seq, kind)
│       ├── net/                  # İnce socket sarmalayıcıları (SRP / DIP)
│       │   ├── framing.py        # recv_exact(), send_all(), EOF vs timeout ayrımı
│       │   └── timeouts.py       # TimeoutConfig & monotonic deadline yardımcıları
│       ├── directory/            # Directory Server (TCP)
│       │   ├── registry.py       # Thread-safe kayıt tablosu (lock yalnızca state'te)
│       │   ├── handler.py        # İstek dispatch (register/deregister/discover)
│       │   └── server.py         # Entrypoint + graceful shutdown
│       ├── measurement/          # Measurement Server (TCP + UDP)
│       │   ├── sessions.py       # Thread-safe aktif oturum tablosu
│       │   ├── tcp_transfers.py  # Upload/download payload + monotonic ölçüm
│       │   ├── udp_responder.py  # Bağımsız UDP thread + loss/delay simülasyonu
│       │   ├── registrar.py      # Startup register / shutdown deregister
│       │   └── server.py         # Entrypoint
│       └── client/               # Client (TCP + UDP + paralel karşılaştırma)
│           ├── runner.py         # Tek sunucu orkestrasyonu (izole hata dönüşü)
│           ├── udp_prober.py     # Tek-soket dispatch veya session-scoped probe
│           ├── comparator.py     # ThreadPool/Thread ile çoklu sunucu koşusu
│           └── cli.py            # Argparse / interaktif menü
├── scripts/
│   ├── run_t1_t9.py
│   └── run_experiments.py        # E1-E3 + opsiyonel Ethernet/Wi-Fi tekrarları
└── tests/
    ├── test_framing.py
    ├── test_registry_concurrency.py
    └── test_udp_timeout_dispatch.py
