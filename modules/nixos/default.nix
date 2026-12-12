{ flake, ... }:
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.octoflow;

  hardening = {
    DynamicUser = true;
    Restart = "always";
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
    PrivateUsers = true;
    RemoveIPC = true;
    KeyringMode = "private";
    DevicePolicy = "closed";
    NoExecPaths = [ "/" ];
    ExecPaths = [ "/nix/store" ];
  };

  withArchive = cfg.s3.bucket != null;
  withDaily = withArchive && cfg.s3.daily.enable;
  dailyPrefix =
    if cfg.s3.daily.prefix != null then cfg.s3.daily.prefix else "${toString cfg.s3.keyPrefix}-daily";
  second = cfg.serve.secondListen != null;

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
  // lib.optionalAttrs (cfg.s3.endpoint != null) { S3_ENDPOINT = cfg.s3.endpoint; };

  port = address: lib.last (lib.splitString ":" address);
  # a unit may listen on its own addresses and on nothing else
  listens = addresses: {
    SocketBindDeny = "any";
    SocketBindAllow = map (a: "tcp:${port a}") (lib.filter (a: a != "") addresses);
  };
  # the receiver and the readers talk to nginx and to the scrape of the
  # metrics, both on this host; the backup talks to the bucket
  onlyThisHost = {
    IPAddressDeny = "any";
    IPAddressAllow = "localhost";
  };
  # The units keep the names and the data directory that they had beside
  # the Go services, when they were the Rust rewrite: a new name would be
  # a new data directory, and the sequences of the events are in it.
  # They share that directory, so one user.
  unit =
    description: command: extra:
    lib.recursiveUpdate {
      inherit description;
      wantedBy = [ "multi-user.target" ];
      environment = cfg.environment // {
        OCTOFLOW_DATA_DIR = "/var/lib/octoflow-rs";
      };
      serviceConfig = hardening // {
        User = "octoflow-rs";
        # the socket holds a delivery while the receiver starts again:
        # GitHub waits for that time
        RestartSec = 1;
        StateDirectory = "octoflow-rs";
        ExecStart = "${lib.getExe cfg.package} ${command}";
        # past its memory the kernel stops this unit, and no other one
        # pays: not the unit that takes the deliveries
        MemoryMax = cfg.memoryMax.${command};
        MemorySwapMax = 0;
        TasksMax = 256;
        LimitNOFILE = 8192;
      };
    } extra;

  # the readers build the same index from the same files, so a client
  # that loses one resumes on the other with its last id
  reader =
    listen: metrics: extra:
    unit "octoflow read server" "serve" (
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
  # systemd stops every unit of a restart before it starts one, so a
  # restart of both readers leaves a moment with none. A deploy restarts
  # only the first reader. Once that one is ready it starts the second one
  # again, when the unit file of the second one is not the one that it
  # started with.
  secondUnit = "/etc/systemd/system/octoflow-rs-serve-2.service";
  started = "/run/octoflow-rs-serve-2.unit";
  readlink = "${pkgs.coreutils}/bin/readlink";

  option =
    path:
    [
      "services"
      "octoflow"
    ]
    ++ path;
  renamed = from: to: lib.mkRenamedOptionModule (option from) (option to);
  removed =
    path:
    lib.mkRemovedOptionModule (option path) "octoflow is the Rust system only: the Go services and NATS are gone, and this option with them.";
in
{
  imports = [
    (renamed [ "shadow" "package" ] [ "package" ])
    (renamed [ "shadow" "ingestListen" ] [ "webhook" "listen" ])
    (renamed [ "shadow" "serveListen" ] [ "serve" "listen" ])
    (renamed [ "shadow" "secondServeListen" ] [ "serve" "secondListen" ])
    (renamed [ "shadow" "firstSequence" ] [ "firstSequence" ])
    (renamed [ "shadow" "memoryMax" ] [ "memoryMax" ])
    (renamed [ "shadow" "retentionDays" ] [ "retentionDays" ])
    (renamed [ "shadow" "s3KeyPrefix" ] [ "s3" "keyPrefix" ])
    (renamed [ "shadow" "s3DailyPrefix" ] [ "s3" "daily" "prefix" ])
    (removed [
      "shadow"
      "enable"
    ])
    (removed [
      "shadow"
      "alone"
    ])
    (removed [
      "shadow"
      "serveReads"
    ])
    (removed [
      "shadow"
      "receiveFirst"
    ])
    (removed [ "natsUrl" ])
    (removed [
      "nats"
      "enable"
    ])
    (removed [
      "sse"
      "listen"
    ])
    (removed [
      "publicIngest"
      "repos"
    ])
    (removed [
      "publicIngest"
      "environmentFile"
    ])
  ];

  options.services.octoflow = {
    enable = lib.mkEnableOption "octoflow, the events of GitHub webhooks as SSE streams, Atom feeds and Parquet files";

    package = lib.mkOption {
      type = lib.types.package;
      default = flake.packages.${pkgs.stdenv.hostPlatform.system}.octoflow-rs;
      defaultText = lib.literalExpression "octoflow.packages.\${system}.octoflow-rs";
    };

    webPackage = lib.mkOption {
      type = lib.types.package;
      default = flake.packages.${pkgs.stdenv.hostPlatform.system}.web;
      defaultText = lib.literalExpression "octoflow.packages.\${system}.web";
      description = "Directory with the landing page. It is apart from `package`, so that a change to the page restarts no service.";
    };

    environment = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      default = { };
      example = {
        DISPATCH_USER_SKIP_EVENTS = "check_run,check_suite,workflow_job,workflow_run,status";
      };
      description = "Environment of every unit.";
    };

    metricsListen = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      default = {
        rs-ingest = "127.0.0.1:9190";
        rs-serve = "127.0.0.1:9191";
        rs-serve-2 = "127.0.0.1:9193";
        rs-archive = "127.0.0.1:9192";
      };
      description = "Prometheus /metrics address of each unit: the receiver, the two readers and the backup. An empty string disables it.";
    };

    metricsTargets = lib.mkOption {
      type = lib.types.attrsOf lib.types.str;
      readOnly = true;
      description = "The entries of `metricsListen` that something listens on with this configuration: no `rs-archive` without a bucket, no `rs-serve-2` without a second reader, and none that is set to an empty string. Build a scrape configuration from this.";
    };

    domain = lib.mkOption {
      type = lib.types.nullOr lib.types.str;
      default = null;
      example = "events.nixpkgs.org";
      description = "When set, nginx serves this name with ACME: the landing page at /, /webhook to the receiver, the rest to the readers.";
    };

    webhook = {
      listen = lib.mkOption {
        type = lib.types.str;
        default = "127.0.0.1:8190";
        description = "The address of the receiver. systemd holds it, so a delivery that arrives while the receiver starts again waits for it.";
      };
      environmentFile = lib.mkOption {
        type = lib.types.nullOr lib.types.path;
        default = null;
        description = "systemd EnvironmentFile with WEBHOOK_SECRET=.";
      };
      accessLog = lib.mkOption {
        type = lib.types.str;
        default = "syslog:server=unix:/dev/log";
        description = "Where nginx logs /webhook, as the first argument of access_log; the default is the one of NixOS. The line is the combined format, then rt= the seconds the request took and len= the bytes received: a delivery that GitHub gave up on shows whether it was large or slow.";
      };
    };

    serve = {
      listen = lib.mkOption {
        type = lib.types.str;
        default = "127.0.0.1:8191";
        description = "The address of the first reader: the SSE API and the feeds.";
      };
      secondListen = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = "127.0.0.1:8192";
        description = "The address of a second reader, so that one answers while the other starts again. `null` runs one reader.";
      };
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
      description = "The memory that each unit may use, by its command, as systemd `MemoryMax`, with no swap. Past it the kernel stops that unit. A reader takes about 50 bytes for each event in its index: 260 MB for 30 days of nixpkgs. The receiver takes less than 100 MB and the backup less than 20 MB.";
    };

    retentionDays = lib.mkOption {
      type = lib.types.ints.unsigned;
      default = 30;
      description = "Days that a file stays on the disk for replay after it is in the bucket; 0 keeps all. Without a bucket no file leaves the disk.";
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

    s3 = {
      bucket = lib.mkOption {
        type = lib.types.nullOr lib.types.str;
        default = null;
        description = "Bucket for the backup of the Parquet files. The backup runs only when it is set.";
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
        type = lib.types.nullOr lib.types.str;
        default = null;
        example = "github-events";
        description = "First path element of the Parquet files in the bucket; needed with `bucket`. It has no default: the backup goes on where it was under its prefix, and under another one the bucket would have a part of the files in each place. The names of the files have the sequences of their events, so a data directory that begins again needs another prefix.";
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
          description = "Write one Parquet file per day from the files of the day before, with `octoflow-rs compact` on a timer. This is the file to offer as a public dataset; the module makes nothing public.";
        };
        prefix = lib.mkOption {
          type = lib.types.nullOr lib.types.str;
          default = null;
          example = "nixpkgs-events";
          description = "First path element of the daily files, `S3_DAILY_PREFIX`. The default is `keyPrefix` with `-daily` appended. `octoflow-rs wipe` must run with the same value, or it does not find the daily files.";
        };
        onCalendar = lib.mkOption {
          type = lib.types.str;
          default = "*-*-* 03:00:00 UTC";
          description = "When the daily file is written, as a systemd calendar expression. The receiver packs the last events of a day some minutes after midnight UTC; run after that.";
        };
      };
    };
  };

  config = lib.mkIf cfg.enable {
    assertions = [
      {
        assertion = cfg.s3.daily.enable -> cfg.s3.bucket != null;
        message = "services.octoflow.s3.daily.enable needs services.octoflow.s3.bucket";
      }
      {
        assertion = cfg.s3.bucket != null -> cfg.s3.keyPrefix != null;
        message = "services.octoflow.s3.bucket needs services.octoflow.s3.keyPrefix: the place of the backup in the bucket. A host that has a backup must keep the prefix that it had; for no backup, leave the bucket out.";
      }
      {
        assertion = lib.all (p: p == null || builtins.match "[^/]([^/]|/[^/])*" p != null) [
          cfg.s3.keyPrefix
          cfg.s3.daily.prefix
        ];
        message = "services.octoflow.s3.keyPrefix and s3.daily.prefix must not be empty, and have no / at an end";
      }
    ];

    # only the units of this module: a key of another unit, as one of the
    # Go services that a host still sets, is no target
    services.octoflow.metricsTargets = lib.filterAttrs (
      name: addr:
      addr != ""
      && {
        rs-ingest = true;
        rs-serve = true;
        rs-serve-2 = second;
        rs-archive = withArchive;
      }
      .${name} or false
    ) cfg.metricsListen;

    # systemd holds the port of the receiver, so a delivery that arrives
    # while the service restarts waits for it. GitHub does not retry a
    # refused delivery.
    systemd.sockets.octoflow-rs-ingest = {
      description = "octoflow receiver socket";
      wantedBy = [ "sockets.target" ];
      listenStreams = [ cfg.webhook.listen ];
      socketConfig.Backlog = 4096;
    };

    systemd.services = {
      octoflow-rs-ingest = unit "octoflow receiver" "ingest" {
        requires = [ "octoflow-rs-ingest.socket" ];
        # NixOS stops a changed unit that has a socket together with the
        # socket, and a delivery in that moment is refused. A restart
        # leaves the socket open, and it holds the deliveries meanwhile.
        stopIfChanged = false;
        environment.WEBHOOK_LISTEN_ADDR = cfg.webhook.listen;
        environment.OCTOFLOW_FIRST_SEQUENCE = toString cfg.firstSequence;
        environment.METRICS_LISTEN_ADDR = cfg.metricsListen.rs-ingest or "";
        serviceConfig =
          onlyThisHost
          // listens [ (cfg.metricsListen.rs-ingest or "") ]
          // {
            EnvironmentFile = lib.optional (cfg.webhook.environmentFile != null) cfg.webhook.environmentFile;
          };
      };

      octoflow-rs-serve = reader cfg.serve.listen (cfg.metricsListen.rs-serve or "") (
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
      octoflow-rs-serve-2 = reader cfg.serve.secondListen (cfg.metricsListen.rs-serve-2 or "") {
        # a deploy leaves it alone; the first reader starts it again
        restartIfChanged = false;
        serviceConfig.ExecStartPost = "+${pkgs.writeShellScript "octoflow-rs-serve-2-started" ''
          ${readlink} -f ${secondUnit} > ${started}
        ''}";
      };
    }
    // lib.optionalAttrs withArchive {
      octoflow-rs-archive = unit "octoflow backup to S3" "archive" {
        wants = [ "network-online.target" ];
        after = [
          "network-online.target"
          "octoflow-rs-ingest.service"
        ];
        environment = s3Environment // {
          OCTOFLOW_RETENTION_DAYS = toString cfg.retentionDays;
          METRICS_LISTEN_ADDR = cfg.metricsListen.rs-archive or "";
        };
        serviceConfig = listens [ (cfg.metricsListen.rs-archive or "") ] // {
          EnvironmentFile = lib.optional (cfg.s3.environmentFile != null) cfg.s3.environmentFile;
        };
      };
    }
    // lib.optionalAttrs withDaily {
      # the daily file, from the packed files on the disk; a run that
      # failed waits for the next timer
      octoflow-rs-compact = unit "octoflow daily Parquet file" "compact" {
        wantedBy = lib.mkForce [ ];
        wants = [ "network-online.target" ];
        after = [ "network-online.target" ];
        environment = s3Environment // {
          S3_DAILY_PREFIX = dailyPrefix;
        };
        serviceConfig = listens [ ] // {
          Type = "oneshot";
          Restart = "no";
          EnvironmentFile = lib.optional (cfg.s3.environmentFile != null) cfg.s3.environmentFile;
        };
      };
    };

    systemd.timers.octoflow-rs-compact = lib.mkIf withDaily {
      description = "octoflow daily Parquet file";
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnCalendar = cfg.s3.daily.onCalendar;
        # a host that was down at that time writes the file when it is back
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
      # stream slots of everyone else. /webhook is not limited: GitHub does
      # not retry a refused delivery.
      commonHttpConfig = ''
        limit_conn_zone $binary_remote_addr zone=octoflow_sse:10m;
        limit_req_zone $binary_remote_addr zone=octoflow_req:10m rate=10r/s;
        log_format octoflow_webhook '$remote_addr - $remote_user [$time_local] "$request" '
          '$status $body_bytes_sent "$http_referer" "$http_user_agent" '
          'rt=$request_time len=$request_length '
          'uct=$upstream_connect_time uht=$upstream_header_time '
          # also for a request that the sender cut: nginx has the headers
          # before the body, and the receiver never sees such a request
          'ev=$http_x_github_event id=$http_x_github_delivery';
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
      upstreams.octoflow-readers.servers =
        lib.genAttrs ([ cfg.serve.listen ] ++ lib.optional second cfg.serve.secondListen)
          (_: {
            max_fails = 0;
          });
      virtualHosts.${cfg.domain} = {
        enableACME = true;
        forceSSL = true;
        locations."= /webhook" = {
          proxyPass = "http://${cfg.webhook.listen}";
          # GitHub delivers up to 25 MB; the NixOS default of 10m would 413 them.
          # Only here: the host may serve other sites with the default.
          extraConfig = ''
            client_max_body_size 25m;
            access_log ${cfg.webhook.accessLog} octoflow_webhook;
          '';
        };
        # the landing page; it reads the SSE routes from its own origin
        locations."= /" = {
          root = "${cfg.webPackage}";
          tryFiles = "/index.html =404";
          # The policy of the page comes with the page: it has the hash
          # of its script. A package without that file has no policy.
          extraConfig = ''
            include ${cfg.webPackage}/headers.con[f];
            add_header Strict-Transport-Security "max-age=15552000" always;
          '';
        };
        # keeps crawlers off the API; the page and the feeds stay open
        locations."= /robots.txt".root = "${cfg.webPackage}";
        # the Atom feeds and /feeds.opml
        locations."/feed" = {
          proxyPass = "http://octoflow-readers";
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
          proxyPass = "http://octoflow-readers";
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
