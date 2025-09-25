
@dataclass
class CaptureCfg:
    depth_endpoint: str
    trade_endpoint: str
    snapshot_endpoint: str
    fut_depth_endpoint: str     
    fut_trade_endpoint: str     #
    fut_snapshot_endpoint: str  
    depth_limit: int
    reconnect_delay: int
    raw_dir: Path

@dataclass
class BarCfg:
    intervals: list[str]
    bucket_usd: float

@dataclass
class Settings:
    project_name: str
    symbols: list[str]
    capture: CaptureCfg
    bars: BarCfg
    logging: dict[str, str] = field(default_factory=dict)

def load_settings(path="config.yaml") -> Settings:
    with open(path) as f:
        cfg = yaml.safe_load(f)

    capture = CaptureCfg(**cfg["capture"])
    capture.raw_dir = Path(capture.raw_dir).expanduser()
    capture.raw_dir.mkdir(parents=True, exist_ok=True)

    return Settings(
        project_name=cfg["project_name"],
        symbols=cfg["symbols"],
        capture=capture,
        bars=BarCfg(**cfg["bars"]),
        logging=cfg.get("logging", {}),
    )

def url(template: str, sym: str, **kw) -> str:
    return template.format(sym=sym, sym_lower=sym.lower(), **kw)



