{ flake, ... }:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.octoflow;

  natsMetrics = lib.splitString ":" (cfg.metricsListen.nats or "");
  # the Go services and NATS; not when the Rust system runs by itself
  withServices = !(cfg.shadow.enable && cfg.shadow.alone);
  withNats = cfg.nats.enable && withServices;
  natsExporter = withNats && cfg.metricsListen.nats or "" != "";

  common = {
    NATS_URL = cfg.natsUrl;
    NATS_STREAM_REPLICAS = "1";
  }
  // cfg.environment;

  hardening = {
    DynamicUser = true;
    Restart = "always";
    RestartSec = 5;
    PrivateTmp = true;
    ProtectSystem = "strict";
    ProtectHome = true;
    NoNewPrivileges = true;
    ProtectKernelTunables = true;
    ProtectKernelModules = true;
    ProtectControlGroups = true;
    RestrictAddressFamilies = [
      "AF_INET"
      "AF_INET6"
      "AF_UNIX"
    ];
    LockPersonality = true;
    CapabilityBoundingSet = "";
    SystemCallFilter = [
      "@system-service"
      "~@privileged"
    ];
    SystemCallArchitectures = "native";
    RestrictNamespaces = true;
    RestrictRealtime = true;
    RestrictSUIDSGID = true;
    PrivateDevices = true;
    ProtectClock = true;
    ProtectHostname = true;
    ProtectKernelLogs = true;
    ProtectProc = "invisible";
    ProcSubset = "pid";
    MemoryDenyWriteExecute = true;
    UMask = "0077";
  };

  readsFromShadow = cfg.shadow.enable && (cfg.shadow.serveReads || cfg.shadow.alone);
  # a copy of each delivery for the other receiver, while both run
  withCopy = cfg.shadow.enable && withServices;
  # which receiver answers GitHub, and which one gets the copy
  shadowFirst = cfg.shadow.enable && (cfg.shadow.receiveFirst || cfg.shadow.alone);
  firstReceiver = if shadowFirst then cfg.shadow.ingestListen else cfg.webhook.listen;
  copyReceiver = if shadowFirst then cfg.webhook.listen else cfg.shadow.ingestListen;
  shadowDailyPrefix =
    if cfg.shadow.s3DailyPrefix != null then
      cfg.shadow.s3DailyPrefix
    else
      "${cfg.shadow.s3KeyPrefix}-daily";
  shadowDaily =
    cfg.shadow.enable && cfg.s3.bucket != null && cfg.s3.daily.enable && cfg.shadow.s3KeyPrefix != null;

  siteEnvironment = {
    SITE_TITLE = cfg.site.title;
    SITE_STREAMS = lib.concatStringsSep "," (
      lib.mapAttrsToList (label: path: "${label}=${path}") cfg.site.streams
    );
  }
  // lib.optionalAttrs (cfg.site.intro != null) { SITE_INTRO = cfg.site.intro; };

  s3Environment = {
    S3_BUCKET = cfg.s3.bucket;
    AWS_REGION = cfg.s3.region;
    S3_KEY_PREFIX = cfg.s3.keyPrefix;
  }
  // lib.optionalAttrs (cfg.s3.endpoint != null) { S3_ENDPOINT = cfg.s3.endpoint; }
  // lib.optionalAttrs (cfg.s3.daily.prefix != null) { S3_DAILY_PREFIX = cfg.s3.daily.prefix; };

  mkService =
    {
      description,
      # subcommand of the octoflow binary
      service,
      environment ? { },
      environmentFile ? null,
    }:
    {
      inherit description;
      wantedBy = [ "multi-user.target" ];
      wants = [ "network-online.target" ];
      after = [ "network-online.target" ] ++ lib.optional cfg.nats.enable "nats.service";
      requires = lib.optional cfg.nats.enable "nats.service";
      environment =
        common
        // lib.optionalAttrs (cfg.metricsListen.${service} or "" != "") {
          METRICS_LISTEN_ADDR = cfg.metricsListen.${service};
        }
        // environment;
      serviceConfig = hardening // {
        ExecStart = "${lib.getExe cfg.package} ${service}";
        EnvironmentFile = lib.optional (environmentFile != null) environmentFile;
      };
    };
in
{
  options.services.octoflow = {
    enable = lib.mkEnableOption "octoflow, GitHub events into NATS JetStream, S3 and SSE";

    package = lib.mkOption {
      type = lib.types.package;
      default = flake.packages.${pkgs.stdenv.hostPlatform.system}.default;
      defaultText = lib.literalExpression "octoflow.packages.\${system}.default";
    };

    webPackage = lib.mkOption {
      type = lib.types.package;
      default = flake.packages.${pkgs.stdenv.hostPlatform.system}.web;
      defaultText = lib.literalExpression "octoflow.packages.\${system}.web";
      description = "Directory with the landing page. It is apart from `package`, so that a change to the page restarts no service.";
    };

    natsUrl = lib.mkOption {
      type = lib.types.str;
      default = "nats://127.0.0.1:4222";
    };

    nats.enable = lib.mkOption {
      type = lib.types.bool;
      default = true;
      description = "Run a local NATS server with JetStream, bound to 127.0.0.1.";
    };

    environment = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      default = { };
      example = {
        NATS_STREAM_MAX_AGE = "30d";
        NATS_STREAM_COPY_MAX_AGE = "7d";
        DISPATCH_USER_SKIP_EVENTS = "check_run,check_suite,workflow_job,workflow_run,status";
      };
      description = "Environment of every unit. The stream settings belong here: each unit applies its own to the stream on start, so they must agree.";
    };

    metricsListen = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      default = {
        webhook = "127.0.0.1:9180";
        dispatcher = "127.0.0.1:9181";
        sse = "127.0.0.1:9182";
        s3 = "127.0.0.1:9183";
        public-ingest = "127.0.0.1:9184";
        nats = "127.0.0.1:9185";
        rs-ingest = "127.0.0.1:9190";
        rs-serve = "127.0.0.1:9191";
        rs-serve-2 = "127.0.0.1:9193";
        rs-archive = "127.0.0.1:9192";
      };
      description = "Prometheus /metrics address per service; an empty string disables it. `nats` is prometheus-nats-exporter in front of the local server's monitoring port.";
    };

    metricsTargets = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      readOnly = true;
      description = "The entries of `metricsListen` that something listens on with this configuration: no `s3` without a bucket, no `public-ingest` without repositories, no `nats` without the local server, and none that is set to an empty string. Build a scrape configuration from this.";
    };

    domain = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "events.nixpkgs.org";
      description = "When set, nginx serves this name with ACME: the dashboard at /, /webhook to the receiver, the rest to the SSE server.";
    };

    webhook = {
      listen = lib.mkOption {
        type = lib.types.str;
        default = "127.0.0.1:8180";
      };
      environmentFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "systemd EnvironmentFile with WEBHOOK_SECRET=. The receiver refuses to start without one unless the file also sets WEBHOOK_ALLOW_UNSIGNED=true.";
      };
      accessLog = lib.mkOption {
        type = lib.types.str;
        default = "syslog:server=unix:/dev/log";
        description = "Where nginx logs /webhook, as the first argument of access_log; the default is the one of NixOS. The line is the combined format, then rt= the seconds the request took and len= the bytes received: a delivery that GitHub gave up on shows whether it was large or slow.";
      };
    };

    shadow = {
      enable = lib.mkEnableOption "the Rust rewrite beside the services. nginx sends it a copy of each delivery; it serves nothing public";
      package = lib.mkOption {
        type = lib.types.package;
        default = flake.packages.${pkgs.stdenv.hostPlatform.system}.octoflow-rs;
        defaultText = lib.literalExpression "octoflow-rs of this flake";
      };
      ingestListen = lib.mkOption {
        type = lib.types.str;
        default = "127.0.0.1:8190";
      };
      serveListen = lib.mkOption {
        type = lib.types.str;
        default = "127.0.0.1:8191";
        description = "The SSE API of the shadow, to compare with the one of `sse.listen`.";
      };
      secondServeListen = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = "127.0.0.1:8192";
        description = "The address of a second reader of the shadow, so that one answers while the other starts again. `null` runs one reader.";
      };
      serveReads = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Whether nginx sends the SSE API of `domain` to the readers of the shadow, and no longer to `sse.listen`. The event ids of the two are not the same numbers: a client that comes back with a `Last-Event-ID` of the other one starts at a wrong place, once.";
      };
      alone = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Whether the Rust system runs by itself: no Go services, no NATS, and no copy of the deliveries. Its receiver answers GitHub and its readers serve the SSE API, as with `receiveFirst` and `serveReads`. The data of NATS and the objects of the services in the bucket stay where they are.";
      };
      s3DailyPrefix = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        defaultText = lib.literalMD "`s3KeyPrefix` with `-daily` appended";
        description = "First path element of the daily files of the shadow. With `alone` it can be the one of the services, `s3.daily.prefix` or `s3.keyPrefix` with `-daily` appended: the daily files have the same columns, so the one series of files goes on.";
      };
      receiveFirst = lib.mkOption {
        type = lib.types.bool;
        default = false;
        description = "Whether the receiver of the shadow answers the deliveries of GitHub, and the receiver of the services gets the copy. Without it, it is the other way. The receiver of the shadow keeps its socket when it starts again, so a deploy refuses no delivery; and what the readers of the shadow serve then does not depend on a copy.";
      };
      firstSequence = lib.mkOption {
        type = lib.types.ints.positive;
        default = 1;
        example = 1000000000;
        description = "The sequence of the first event of a data directory that has none. Above 1 it leaves room below: `octoflow-rs import` puts older events of an archive there. It changes nothing for a directory that has events.";
      };
      memoryMax = lib.mkOption {
        type = lib.types.attrsOf lib.types.str;
        default = {
          ingest = "256M";
          serve = "1G";
          archive = "128M";
          compact = "1G";
        };
        description = "The memory that each unit of the shadow may use, by its command, as systemd `MemoryMax`, with no swap. Past it the kernel stops that unit. A reader takes about 50 bytes for each event in its index: 260 MB for 30 days of nixpkgs. The receiver takes less than 100 MB and the backup less than 20 MB.";
      };
      s3KeyPrefix = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = "github-events-rs";
        description = "Where the shadow uploads its Parquet files in `s3.bucket`, apart from `s3.keyPrefix`. `null` uploads nothing, and then no file leaves the disk.";
      };
      retentionDays = lib.mkOption {
        type = lib.types.ints.unsigned;
        default = 30;
        description = "Days that an uploaded file stays on the disk for replay; 0 keeps all.";
      };
    };

    site = {
      title = lib.mkOption {
        type = lib.types.str;
        default = "Octoflow";
        description = "Name of this deployment on the landing page.";
      };
      intro = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "Live GitHub events of the NixOS organization.";
        description = "Introduction on the landing page, in place of the general one.";
      };
      streams = lib.mkOption {
        type = lib.types.attrsOf lib.types.str;
        default = { };
        example = {
          "NixOS/nixpkgs" = "/events/repo/4542716";
        };
        description = "Streams the landing page offers first, as label to SSE route: the repositories or organizations that send their events here.";
      };
    };

    sse.listen = lib.mkOption {
      type = lib.types.str;
      default = "127.0.0.1:8181";
    };

    s3 = {
      bucket = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Bucket for the parquet history. The s3 service runs only when it is set.";
      };
      endpoint = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "https://fsn1.your-objectstorage.com";
      };
      region = lib.mkOption {
        type = lib.types.str;
        default = "auto";
        example = "fsn1";
        description = "Hetzner Object Storage expects its location, R2 auto.";
      };
      keyPrefix = lib.mkOption {
        type = lib.types.str;
        default = "github-events";
      };
      environmentFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "systemd EnvironmentFile with AWS_ACCESS_KEY_ID= and AWS_SECRET_ACCESS_KEY=.";
      };
      daily = {
        enable = lib.mkOption {
          type = lib.types.bool;
          default = false;
          description = "Write one Parquet file per day from the batch files of the day before, with `octoflow compact` on a timer. This is the file to offer as a public dataset; the module makes nothing public.";
        };
        prefix = lib.mkOption {
          type = lib.types.nullOr lib.types.str;
          default = null;
          example = "nixpkgs-events";
          description = "First path element of the daily files, `S3_DAILY_PREFIX`. The default is `keyPrefix` with `-daily` appended. `octoflow wipe` must run with the same value, or it does not find the daily files.";
        };
        onCalendar = lib.mkOption {
          type = lib.types.str;
          default = "*-*-* 03:00:00 UTC";
          description = "When the compaction runs, as a systemd calendar expression. The s3 service uploads the last events of a day up to `S3_BATCH_TIMEOUT` after midnight UTC; run after that.";
        };
      };
    };

    publicIngest = {
      repos = lib.mkOption {
        type = lib.types.listOf lib.types.str;
        default = [ ];
        example = [ "NixOS/nixpkgs" ];
        description = ''
          Repositories read from the Events API and GH Archive, for those
          without a webhook. Do not list a repository that also has a
          webhook: the two sources use different ids, so its events would
          arrive twice.
        '';
      };
      environmentFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "systemd EnvironmentFile with GITHUB_TOKEN=. Without it the Events API allows 60 requests per hour.";
      };
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.s3.daily.enable -> cfg.s3.bucket != null;
        message = "services.octoflow.s3.daily.enable needs services.octoflow.s3.bucket";
      }
    ];

    services.octoflow.metricsTargets = lib.filterAttrs (
      unit: addr:
      addr != ""
      && {
        webhook = withServices;
        dispatcher = withServices;
        sse = withServices;
        s3 = cfg.s3.bucket != null && withServices;
        public-ingest = cfg.publicIngest.repos != [ ] && withServices;
        nats = withNats;
        rs-ingest = cfg.shadow.enable;
        rs-serve = cfg.shadow.enable;
        rs-serve-2 = cfg.shadow.enable && cfg.shadow.secondServeListen != null;
        rs-archive = cfg.shadow.enable && cfg.s3.bucket != null && cfg.shadow.s3KeyPrefix != null;
      }
      .${unit} or true
    ) cfg.metricsListen;

    services.nats = lib.mkIf withNats {
      enable = true;
      jetstream = true;
      settings.host = "127.0.0.1";
      # the receiver accepts 25 MB deliveries, GitHub's limit; the stored event adds an envelope.
      settings.max_payload = 32 * 1024 * 1024;
      settings.http = lib.mkIf natsExporter "127.0.0.1:8222";
    };

    services.prometheus.exporters.nats = lib.mkIf natsExporter {
      enable = true;
      listenAddress = lib.head natsMetrics;
      port = lib.toInt (lib.last natsMetrics);
      url = "http://127.0.0.1:8222";
      extraFlags = [
        "-varz"
        "-connz"
        "-healthz"
        "-jsz=all"
      ];
    };

    # systemd holds the port of the receiver, so a delivery that arrives
    # while the service restarts waits for it. GitHub does not retry a
    # refused delivery, and a restart of nats restarts the receiver too.
    systemd.sockets.octoflow-webhook = lib.mkIf withServices {
      description = "octoflow webhook receiver socket";
      wantedBy = [ "sockets.target" ];
      listenStreams = [ cfg.webhook.listen ];
      socketConfig.Backlog = 4096;
    };

    systemd.services =
      lib.optionalAttrs withServices (
        {
          octoflow-webhook =
            let
              unit = mkService {
                description = "octoflow webhook receiver";
                service = "webhook";
                environment.WEBHOOK_LISTEN_ADDR = cfg.webhook.listen;
                inherit (cfg.webhook) environmentFile;
              };
            in
            unit
            // {
              # without the socket the process would bind the port itself, and
              # the socket unit could not take it any more
              requires = unit.requires ++ [ "octoflow-webhook.socket" ];
              after = unit.after ++ [ "octoflow-webhook.socket" ];
              # NixOS stops a changed unit before the switch and starts it after,
              # and it stops the socket of a socket-activated unit with it: the
              # port would be closed for those seconds. A restart after the
              # switch keeps the socket open.
              stopIfChanged = false;
            };

          octoflow-dispatcher = mkService {
            description = "octoflow event dispatcher";
            service = "dispatcher";
          };

          octoflow-sse = mkService {
            description = "octoflow SSE server";
            service = "sse";
            environment = siteEnvironment // {
              SSE_LISTEN_ADDR = cfg.sse.listen;
            };
          };
        }
        // lib.optionalAttrs (cfg.s3.bucket != null) {
          octoflow-s3 = mkService {
            description = "octoflow S3 parquet writer";
            service = "s3";
            environment = s3Environment;
            inherit (cfg.s3) environmentFile;
          };
        }
        // lib.optionalAttrs (cfg.s3.bucket != null && cfg.s3.daily.enable) {
          # not from mkService: it reads only the bucket, so it does not wait
          # for nats, and a run that failed waits for the next timer
          octoflow-compact = {
            description = "octoflow daily Parquet file";
            wants = [ "network-online.target" ];
            after = [ "network-online.target" ];
            environment = common // s3Environment;
            serviceConfig = hardening // {
              Type = "oneshot";
              Restart = "no";
              ExecStart = "${lib.getExe cfg.package} compact";
              EnvironmentFile = lib.optional (cfg.s3.environmentFile != null) cfg.s3.environmentFile;
            };
          };
        }
        // lib.optionalAttrs (cfg.publicIngest.repos != [ ]) {
          octoflow-public-ingest = mkService {
            description = "octoflow Events API and GH Archive ingest";
            service = "public-ingest";
            environment.PUBLIC_REPOS = lib.concatStringsSep "," cfg.publicIngest.repos;
            inherit (cfg.publicIngest) environmentFile;
          };
        }
      )
      // lib.optionalAttrs cfg.shadow.enable (
        let
          port = address: lib.last (lib.splitString ":" address);
          # a unit may listen on its own addresses and on nothing else
          listens = addresses: {
            SocketBindDeny = "any";
            SocketBindAllow = map (a: "tcp:${port a}") (lib.filter (a: a != "") addresses);
          };
          # the receiver and the readers talk to nginx and to the scrape of
          # the metrics, both on this host; the backup talks to the bucket
          onlyThisHost = {
            IPAddressDeny = "any";
            IPAddressAllow = "localhost";
          };
          # the units share one data directory, so one user
          shadowUnit =
            description: command: extra:
            lib.recursiveUpdate {
              inherit description;
              wantedBy = [ "multi-user.target" ];
              environment = cfg.environment // {
                OCTOFLOW_DATA_DIR = "/var/lib/octoflow-rs";
              };
              serviceConfig = hardening // {
                User = "octoflow-rs";
                # nginx gives the copy of a delivery 2 seconds. The socket
                # holds it while the unit starts again, so that must be sooner.
                RestartSec = 1;
                StateDirectory = "octoflow-rs";
                ExecStart = "${lib.getExe cfg.shadow.package} ${command}";
                # past its memory the kernel stops this unit, and no other
                # one pays: the services, or the unit that takes deliveries
                MemoryMax = cfg.shadow.memoryMax.${command};
                MemorySwapMax = 0;
                TasksMax = 256;
                LimitNOFILE = 8192;
                # beyond the settings of the services
                PrivateUsers = true;
                RemoveIPC = true;
                KeyringMode = "private";
                DevicePolicy = "closed";
                NoExecPaths = [ "/" ];
                ExecPaths = [ "/nix/store" ];
              };
            } extra;
        in
        {
          octoflow-rs-ingest = shadowUnit "octoflow shadow receiver" "ingest" {
            requires = [ "octoflow-rs-ingest.socket" ];
            # NixOS stops a changed unit that has a socket together with the
            # socket, and a delivery in that moment is refused. A restart
            # leaves the socket open, and it holds the deliveries meanwhile.
            stopIfChanged = false;
            environment.WEBHOOK_LISTEN_ADDR = cfg.shadow.ingestListen;
            environment.OCTOFLOW_FIRST_SEQUENCE = toString cfg.shadow.firstSequence;
            environment.METRICS_LISTEN_ADDR = cfg.metricsListen.rs-ingest or "";
            serviceConfig =
              onlyThisHost
              // listens [ (cfg.metricsListen.rs-ingest or "") ]
              // {
                EnvironmentFile = lib.optional (cfg.webhook.environmentFile != null) cfg.webhook.environmentFile;
              };
          };
        }
        // (
          let
            # the readers build the same index from the same files, so a
            # client that loses one resumes on the other with its last id
            reader =
              listen: metrics: extra:
              shadowUnit "octoflow shadow SSE server" "serve" (
                lib.recursiveUpdate {
                  after = [ "octoflow-rs-ingest.service" ];
                  environment = siteEnvironment // {
                    SSE_LISTEN_ADDR = listen;
                    METRICS_LISTEN_ADDR = metrics;
                  };
                  serviceConfig =
                    onlyThisHost
                    // listens [
                      listen
                      metrics
                    ]
                    // {
                      # ready is when the index is loaded, not when the process is up
                      Type = "notify";
                      # a reader reads the files and writes none
                      StateDirectory = "octoflow-rs::ro";
                    };
                } extra
              );
            second = cfg.shadow.secondServeListen != null;
            # systemd stops every unit of a restart before it starts one, so
            # a restart of both readers leaves a moment with none. A deploy
            # restarts only the first reader. Once that one is ready it
            # starts the second one again, when the unit file of the second
            # one is not the one that it started with.
            secondUnit = "/etc/systemd/system/octoflow-rs-serve-2.service";
            started = "/run/octoflow-rs-serve-2.unit";
            readlink = "${pkgs.coreutils}/bin/readlink";
          in
          {
            octoflow-rs-serve = reader cfg.shadow.serveListen (cfg.metricsListen.rs-serve or "") (
              lib.optionalAttrs second {
                # a change of the second reader alone must reach it too
                restartTriggers = [ config.systemd.units."octoflow-rs-serve-2.service".unit ];
                # "+": as root, outside the sandbox of the unit
                serviceConfig.ExecStartPost = "+${pkgs.writeShellScript "octoflow-rs-serve-roll" ''
                  if [ "$(cat ${started} 2>/dev/null)" = "$(${readlink} -f ${secondUnit})" ]; then
                    exit 0
                  fi
                  exec ${config.systemd.package}/bin/systemctl --no-block restart octoflow-rs-serve-2.service
                ''}";
              }
            );
          }
          // lib.optionalAttrs second {
            octoflow-rs-serve-2 = reader cfg.shadow.secondServeListen (cfg.metricsListen.rs-serve-2 or "") {
              # a deploy leaves it alone; the first reader starts it again
              restartIfChanged = false;
              serviceConfig.ExecStartPost = "+${pkgs.writeShellScript "octoflow-rs-serve-2-started" ''
                ${readlink} -f ${secondUnit} > ${started}
              ''}";
            };
          }
        )
        // lib.optionalAttrs (cfg.s3.bucket != null && cfg.shadow.s3KeyPrefix != null) {
          octoflow-rs-archive = shadowUnit "octoflow shadow backup to S3" "archive" {
            wants = [ "network-online.target" ];
            after = [
              "network-online.target"
              "octoflow-rs-ingest.service"
            ];
            environment = s3Environment // {
              S3_KEY_PREFIX = cfg.shadow.s3KeyPrefix;
              OCTOFLOW_RETENTION_DAYS = toString cfg.shadow.retentionDays;
              METRICS_LISTEN_ADDR = cfg.metricsListen.rs-archive or "";
            };
            serviceConfig = listens [ (cfg.metricsListen.rs-archive or "") ] // {
              EnvironmentFile = lib.optional (cfg.s3.environmentFile != null) cfg.s3.environmentFile;
            };
          };
        }
        // lib.optionalAttrs shadowDaily {
          # the daily file of the shadow, from its packed files on the disk;
          # a run that failed waits for the next timer
          octoflow-rs-compact = shadowUnit "octoflow shadow daily Parquet file" "compact" {
            wantedBy = lib.mkForce [ ];
            wants = [ "network-online.target" ];
            after = [ "network-online.target" ];
            environment = s3Environment // {
              S3_KEY_PREFIX = cfg.shadow.s3KeyPrefix;
              S3_DAILY_PREFIX = shadowDailyPrefix;
            };
            serviceConfig = listens [ ] // {
              Type = "oneshot";
              Restart = "no";
              EnvironmentFile = lib.optional (cfg.s3.environmentFile != null) cfg.s3.environmentFile;
            };
          };
        }
      );

    systemd.sockets.octoflow-rs-ingest = lib.mkIf cfg.shadow.enable {
      description = "octoflow shadow receiver socket";
      wantedBy = [ "sockets.target" ];
      listenStreams = [ cfg.shadow.ingestListen ];
      socketConfig.Backlog = 4096;
    };

    systemd.timers.octoflow-rs-compact = lib.mkIf shadowDaily {
      description = "octoflow shadow daily Parquet file";
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnCalendar = cfg.s3.daily.onCalendar;
        Persistent = true;
      };
    };

    systemd.timers.octoflow-compact =
      lib.mkIf (cfg.s3.bucket != null && cfg.s3.daily.enable && withServices)
        {
          description = "octoflow daily Parquet file";
          wantedBy = [ "timers.target" ];
          timerConfig = {
            OnCalendar = cfg.s3.daily.onCalendar;
            # a host that was down at that time compacts when it is back
            Persistent = true;
          };
        };

    services.nginx = lib.mkIf (cfg.domain != null) {
      # nginx is in front of the receiver, and GitHub does not retry a
      # refused delivery: a config change reloads nginx, where NixOS would
      # restart it
      enableReload = lib.mkDefault true;
      enable = true;
      recommendedProxySettings = true;
      recommendedTlsSettings = true;
      # one browser needs a handful of streams; a flood must not take the
      # SSE_MAX_CLIENTS slots of everyone else. /webhook is not limited:
      # GitHub does not retry a refused delivery.
      commonHttpConfig = ''
        limit_conn_zone $binary_remote_addr zone=octoflow_sse:10m;
        limit_req_zone $binary_remote_addr zone=octoflow_req:10m rate=10r/s;
        log_format octoflow_webhook '$remote_addr - $remote_user [$time_local] "$request" '
          '$status $body_bytes_sent "$http_referer" "$http_user_agent" '
          'rt=$request_time len=$request_length '
          'uct=$upstream_connect_time uht=$upstream_header_time';
      '';
      # A feed is one document for every reader of it, and feed readers
      # ask again and again: nginx keeps each one for the minute that the
      # server names (s-maxage), and then asks the server with the ETag of
      # its copy.
      proxyCachePath.octoflow_feed = {
        enable = true;
        keysZoneName = "octoflow_feed";
        keysZoneSize = "10m";
        maxSize = "256m";
        inactive = "10m";
      };
      # a reader that starts again refuses the connection, and nginx then
      # asks the other one: a deploy does not show to a client that connects.
      # max_fails=0: nginx never sets a reader aside. By default one refused
      # connection sets it aside for 10 seconds, and when the other reader
      # then starts again, nginx has none.
      upstreams.octoflow-readers = lib.mkIf readsFromShadow {
        servers =
          lib.genAttrs
            (
              [ cfg.shadow.serveListen ]
              ++ lib.optional (cfg.shadow.secondServeListen != null) cfg.shadow.secondServeListen
            )
            (_: {
              max_fails = 0;
            });
      };
      virtualHosts.${cfg.domain} = {
        enableACME = true;
        forceSSL = true;
        locations."= /webhook" = {
          proxyPass = "http://${firstReceiver}";
          # GitHub delivers up to 25 MB; the NixOS default of 10m would 413 them.
          # Only here: the host may serve other sites with the default.
          extraConfig = ''
            client_max_body_size 25m;
            access_log ${cfg.webhook.accessLog} octoflow_webhook;
          ''
          + lib.optionalString withCopy ''
            mirror /octoflow-shadow;
            mirror_request_body on;
          '';
        };
        # nginx sends a copy of each delivery here and drops the answer: to
        # the shadow, or with `shadow.receiveFirst` to the receiver of the
        # services.
        # It still waits for it before it takes the next request of the
        # connection, so a shadow that hangs must be cut off soon.
        locations."= /octoflow-shadow" = lib.mkIf withCopy {
          proxyPass = "http://${copyReceiver}/webhook";
          extraConfig = ''
            internal;
            proxy_connect_timeout 1s;
            proxy_send_timeout 2s;
            proxy_read_timeout 2s;
          '';
        };
        # the dashboard page; it reads the SSE routes from its own origin
        locations."= /" = {
          root = "${cfg.webPackage}";
          tryFiles = "/index.html =404";
        };
        # keeps crawlers off the API; the page and the feeds stay open
        locations."= /robots.txt".root = "${cfg.webPackage}";
        # the Atom feeds and /feeds.opml, which only the Rust readers have
        locations."/feed" = {
          proxyPass = if readsFromShadow then "http://octoflow-readers" else "http://${cfg.sse.listen}";
          extraConfig = ''
            limit_req zone=octoflow_req burst=20 nodelay;
            proxy_cache octoflow_feed;
            proxy_cache_key $scheme$host$request_uri;
            # Many readers of one feed that is not in the cache: one request.
            # The others wait for it as long as a reader may take: it waits
            # up to 10 seconds for its turn, and then reads.
            proxy_cache_lock on;
            proxy_cache_lock_timeout 20s;
            proxy_cache_lock_age 20s;
            proxy_cache_revalidate on;
            # Never a copy that is past its minute: a document with an
            # event that was wiped since must not stay, also not while the
            # readers are busy and refuse the request for the new one.
            proxy_cache_use_stale off;
            proxy_http_version 1.1;
            proxy_set_header Connection "";
            gzip on;
            gzip_proxied any;
            gzip_types application/atom+xml text/x-opml;
            # not gzip_vary, also when the host has it on: a 304 that nginx
            # answers from its copy does not go through the gzip filter,
            # and must name the header too
            gzip_vary off;
            add_header Vary Accept-Encoding always;
          '';
        };
        locations."/" = {
          proxyPass = if readsFromShadow then "http://octoflow-readers" else "http://${cfg.sse.listen}";
          # SSE streams stay open; nginx must not buffer or time them out.
          extraConfig = ''
            limit_conn octoflow_sse 20;
            limit_req zone=octoflow_req burst=20 nodelay;
            proxy_buffering off;
            proxy_cache off;
            proxy_read_timeout 1h;
            proxy_http_version 1.1;
            proxy_set_header Connection "";
          '';
        };
      };
    };
  };
}
