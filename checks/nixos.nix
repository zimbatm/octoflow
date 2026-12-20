{ pkgs, flake, ... }:
pkgs.testers.runNixOSTest {
  name = "octoflow";

  nodes.machine =
    {
      config,
      lib,
      pkgs,
      ...
    }:
    {
      imports = [ flake.nixosModules.default ];
      virtualisation.memorySize = 2048;

      assertions = [
        {
          assertion =
            builtins.attrNames config.services.octoflow.metricsTargets == [
              "rs-archive"
              "rs-ingest"
              "rs-serve"
              "rs-serve-2"
            ];
          message = "metricsTargets must list the units that run";
        }
      ];
      environment.systemPackages = [
        pkgs.curl
        pkgs.openssl
        pkgs.jq
        pkgs.duckdb
        flake.packages.${pkgs.stdenv.hostPlatform.system}.octoflow-rs
      ];

      systemd.services.rustfs = {
        wantedBy = [ "multi-user.target" ];
        environment = {
          RUSTFS_ACCESS_KEY = "testkey";
          RUSTFS_SECRET_KEY = "testsecret";
        };
        serviceConfig = {
          ExecStart = "${pkgs.rustfs}/bin/rustfs server --address 127.0.0.1:9000 /var/lib/rustfs";
          StateDirectory = "rustfs";
        };
      };

      # the module asks for a certificate; the test has no ACME server
      services.nginx.virtualHosts."octoflow.test" = {
        enableACME = lib.mkForce false;
        forceSSL = lib.mkForce false;
      };
      # a second configuration to switch to, as a deploy does: it changes
      # the settings of the receiver and of both readers
      system.switch.enable = true;
      specialisation.roll.configuration = {
        services.octoflow.site.title = lib.mkForce "Octoflow rolled";
        systemd.services.octoflow-rs-ingest.environment.OCTOFLOW_ROLLED = "1";
      };
      # and one that changes only the readers
      specialisation.readsRolled.configuration.services.octoflow.site.title =
        lib.mkForce "Octoflow reads";
      # and one whose receiver packs nothing for an hour: what it takes
      # stays in the log
      specialisation.slowPack.configuration.systemd.services.octoflow-rs-ingest.environment.OCTOFLOW_ROTATE_SECS =
        lib.mkForce "3600";

      # a segment is packed after 5 minutes; the test does not wait that long
      systemd.services.octoflow-rs-ingest.environment.OCTOFLOW_ROTATE_SECS = "2";

      services.octoflow = {
        enable = true;
        domain = "octoflow.test";
        # room below the first event, for the import at the end
        firstSequence = 1000000;
        site.streams."numtide/x" = "/events/repo/111";
        webhook.environmentFile = pkgs.writeText "webhook.env" "WEBHOOK_SECRET=s3cret";
        s3 = {
          bucket = "octoflow";
          # two prefixes that are no default and that do not follow from
          # each other, as a host that took over an older archive has them
          keyPrefix = "vm-events";
          daily.prefix = "vm-daily";
          endpoint = "http://127.0.0.1:9000";
          region = "us-east-1";
          daily.enable = true;
          environmentFile = pkgs.writeText "s3.env" ''
            AWS_ACCESS_KEY_ID=testkey
            AWS_SECRET_ACCESS_KEY=testsecret
          '';
        };
      };
    };

  testScript = ''
    # systemd-analyze security: 0 is locked down, 10 is open
    EXPOSURE = 1.5
    import json

    payload = json.dumps({
      "action": "opened",
      "pull_request": {"number": 7, "user": {"id": 2}},
      "repository": {"id": 111, "full_name": "numtide/x", "owner": {"login": "numtide", "id": 222}},
      "organization": {"login": "numtide", "id": 222},
      "sender": {"login": "zimbatm", "id": 2},
    })

    machine.wait_for_open_port(9000)
    # the port opens before rustfs answers: a PUT in that moment gets an error
    machine.wait_until_succeeds(
      "curl -sf -X PUT --aws-sigv4 aws:amz:us-east-1:s3 --user testkey:testsecret http://127.0.0.1:9000/octoflow",
      timeout=60,
    )
    for unit in ["octoflow-rs-ingest", "octoflow-rs-serve", "octoflow-rs-archive", "nginx"]:
      machine.wait_for_unit(unit + ".service")
    machine.wait_for_open_port(8191)
    machine.wait_for_open_port(80)

    # The daily file of the test is that of one UTC day, and the test
    # takes some minutes: it does not begin in the half hour before
    # midnight.
    to_midnight = 86400 - int(machine.succeed("date -u +%s").strip()) % 86400
    if to_midnight < 1800:
      machine.sleep(to_midnight + 5)
    day0 = machine.succeed("date -u +%F").strip()

    machine.succeed(f"printf '%s' '{payload}' > /tmp/payload.json")
    sig = machine.succeed(
      "openssl dgst -sha256 -hmac s3cret /tmp/payload.json | awk '{print $2}'"
    ).strip()

    def deliver(signature):
      return machine.succeed(
        "curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:8190/webhook "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: pull_request' "
        f"-H 'X-GitHub-Delivery: vm-1' -H 'X-Hub-Signature-256: {signature}' "
        "--data-binary @/tmp/payload.json"
      ).strip()

    with subtest("a signed delivery is accepted, a forged one is not"):
      assert deliver("sha256=00") == "401"
      assert deliver(f"sha256={sig}") == "200"

    with subtest("the event leaves through SSE on its org, repo and pr routes, once, and is uploaded"):
      machine.wait_until_succeeds(
        "(timeout 3 curl -sN 'http://127.0.0.1:8191/events?last=10&payload=none' || true) | grep -q '\"id\":\"vm-1\"'",
        timeout=30,
      )
      for route in ["org/222", "repo/111", "pr/111/7", "pr/numtide/x/7"]:
        out = machine.succeed(
          f"(timeout 3 curl -sN 'http://127.0.0.1:8191/events/{route}?last=10' || true) | grep -c '\"id\":\"vm-1\"' || true"
        ).strip()
        assert out == "1", f"{route}: {out} events"
      machine.wait_until_succeeds(
        "curl -sf --aws-sigv4 aws:amz:us-east-1:s3 --user testkey:testsecret 'http://127.0.0.1:9000/octoflow?list-type=2&prefix=vm-events/' "
        "| grep -q '00000000000001000000-00000000000001000000.parquet'",
        timeout=60,
      )

    with subtest("each unit has its metrics"):
      # the receiver also has them beside /webhook
      machine.succeed("curl -sf http://127.0.0.1:8190/metrics | grep >/dev/null '^octoflow_webhook_requests_total{'")
      machine.succeed("curl -sf http://127.0.0.1:9190/metrics | grep >/dev/null 'octoflow_webhook_requests_total{event_type=\"pull_request\",organization=\"numtide\",status=\"success\"} 1'")
      for name in ["octoflow_webhook_request_duration_seconds_count", "octoflow_webhook_payload_size_bytes_count", "octoflow_wal_next_sequence 1000001", "octoflow_pack_files_total 1"]:
        machine.succeed(f"curl -sf http://127.0.0.1:9190/metrics | grep >/dev/null '^{name}'")
      for name in ["octoflow_sse_clients 0", "octoflow_stream_messages 1", "octoflow_stream_last_event_timestamp_seconds", "octoflow_store_files 1", "octoflow_sse_events_sent_total{route=\"pr\"} [1-9]"]:
        machine.wait_until_succeeds(f"curl -sf http://127.0.0.1:9191/metrics | grep >/dev/null '^{name}'", timeout=30)
      for name in ["octoflow_archive_files_uploaded_total 1", "octoflow_archive_cursor_sequence 1000000", "octoflow_archive_files_waiting 0"]:
        machine.succeed(f"curl -sf http://127.0.0.1:9192/metrics | grep >/dev/null '^{name}'")
      machine.succeed("curl -sf http://127.0.0.1:9191/healthz")

    with subtest("the reader answers /site and /status"):
      machine.succeed("curl -sf http://127.0.0.1:8191/site | jq -e '.title == \"Octoflow\" and .streams[0].label == \"numtide/x\" and .streams[0].path == \"/events/repo/111\"'")
      machine.succeed("curl -sf http://127.0.0.1:8191/status | jq -e '.step == 60 and (.events | length) == 1440 and .events_24h == 1 and .refused_24h == 0 and .last_event != null'")

    machine.succeed(
      "head -c 2097152 /dev/zero | tr '\\0' x > /tmp/pad.txt && "
      "jq -c --rawfile pad /tmp/pad.txt '. + {padding: $pad}' /tmp/payload.json > /tmp/big.json"
    )
    bigsig = machine.succeed("openssl dgst -sha256 -hmac s3cret /tmp/big.json | awk '{print $2}'").strip()

    with subtest("a forged delivery costs the receiver no body, and a refused one is counted"):
      # curl asks before it sends 2 MiB (Expect: 100-continue), and the
      # receiver refuses from the headers: no byte of the body is sent
      code = machine.succeed(
        "curl -s -o /dev/null -w '%{http_code} %{size_upload}' --expect100-timeout 10 -X POST http://127.0.0.1:8190/webhook "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: push' -H 'X-GitHub-Delivery: vm-forged' "
        "-H 'X-Hub-Signature-256: sha256=00' --data-binary @/tmp/big.json"
      ).strip()
      assert code == "401 0", f"forged: status and bytes of the body sent: {code}"
      machine.succeed("printf 'not json' > /tmp/bad.json")
      badsig = machine.succeed("openssl dgst -sha256 -hmac s3cret /tmp/bad.json | awk '{print $2}'").strip()
      code = machine.succeed(
        "curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:8190/webhook "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: push' -H 'X-GitHub-Delivery: vm-bad' "
        f"-H 'X-Hub-Signature-256: sha256={badsig}' --data-binary @/tmp/bad.json"
      ).strip()
      assert code == "400", f"not JSON: {code}"
      machine.wait_until_succeeds("sleep 11; curl -sf http://127.0.0.1:8191/status | jq -e '.refused_24h == 1'", timeout=40)

    with subtest("a delivery that is sent twice is stored once"):
      for _ in range(2):
        code = machine.succeed(
          "curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1:8190/webhook "
          "-H 'Content-Type: application/json' -H 'X-GitHub-Event: pull_request' -H 'X-GitHub-Delivery: vm-twice' "
          f"-H 'X-Hub-Signature-256: sha256={sig}' --data-binary @/tmp/payload.json"
        ).strip()
        assert code == "200", f"a delivery sent twice: {code}"
      machine.succeed("curl -sf http://127.0.0.1:9190/metrics | grep >/dev/null 'organization=\"numtide\",status=\"duplicate\"} 1'")
      out = machine.succeed("(timeout 3 curl -sN 'http://127.0.0.1:8191/events/pr/111/7?last=50&payload=none' || true) | grep -c '\"id\":\"vm-twice\"' || true").strip()
      assert out == "1", f"vm-twice is in the stream {out} times"

    def through_nginx(delivery):
      return machine.succeed(
        "curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1/webhook -H 'Host: octoflow.test' "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: pull_request' "
        f"-H 'X-GitHub-Delivery: {delivery}' -H 'X-Hub-Signature-256: sha256={sig}' "
        "--data-binary @/tmp/payload.json"
      ).strip()

    with subtest("nginx passes a delivery to the receiver, also one of 2 MiB"):
      assert through_nginx("vm-nginx") == "200"
      # the log line names the delivery, for one that the sender cuts
      machine.wait_until_succeeds("journalctl -u nginx -o cat | grep '\" 200 .* ev=pull_request id=vm-nginx$'", timeout=30)
      machine.wait_until_succeeds(
        "(timeout 3 curl -sN 'http://127.0.0.1:8191/events/pr/111/7?last=10&payload=none' || true) | grep -q '\"id\":\"vm-nginx\"'",
        timeout=30,
      )
      code = machine.succeed(
        "curl -s -o /dev/null -w '%{http_code}' -X POST http://127.0.0.1/webhook -H 'Host: octoflow.test' "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: push' "
        f"-H 'X-GitHub-Delivery: vm-big' -H 'X-Hub-Signature-256: sha256={bigsig}' "
        "--data-binary @/tmp/big.json"
      ).strip()
      assert code == "200", f"big delivery through nginx: {code}"
      machine.wait_until_succeeds(
        "(timeout 3 curl -sN 'http://127.0.0.1:8191/events/type/push?last=5&payload=none' || true) | grep -q '\"id\":\"vm-big\"'",
        timeout=30,
      )

    with subtest("the units are locked down"):
      for unit in ["octoflow-rs-ingest", "octoflow-rs-serve", "octoflow-rs-serve-2", "octoflow-rs-archive"]:
        exposure = machine.succeed(f"systemd-analyze security --no-pager {unit}.service | tail -1 | grep -oE '[0-9]+\\.[0-9]+' | head -1").strip()
        print(f"{unit}: exposure {exposure}")
        assert float(exposure) <= EXPOSURE, f"{unit}: exposure {exposure}"
        limits = machine.succeed(f"systemctl show {unit} -p MemoryMax -p MemorySwapMax").split()
        assert "MemoryMax=infinity" not in limits and "MemorySwapMax=0" in limits, f"{unit}: {limits}"
      # a reader has the files read-only, the receiver does not
      reader = machine.succeed("systemctl show octoflow-rs-serve -p MainPID --value").strip()
      machine.fail(f"nsenter -t {reader} -m touch /var/lib/octoflow-rs/parquet/x")
      receiver = machine.succeed("systemctl show octoflow-rs-ingest -p MainPID --value").strip()
      machine.succeed(f"nsenter -t {receiver} -m sh -c 'touch /var/lib/octoflow-rs/x && rm /var/lib/octoflow-rs/x'")
      # the receiver and the readers reach this host only; the backup reaches the bucket
      for unit in ["octoflow-rs-ingest", "octoflow-rs-serve"]:
        assert "IPAddressDeny=" in machine.succeed(f"systemctl show {unit} -p IPAddressDeny") and machine.succeed(f"systemctl show {unit} -p IPAddressDeny --value").strip() != "", unit

    rs = (
      "OCTOFLOW_DATA_DIR=/var/lib/octoflow-rs S3_BUCKET=octoflow S3_ENDPOINT=http://127.0.0.1:9000 AWS_REGION=us-east-1 "
      "AWS_ACCESS_KEY_ID=testkey AWS_SECRET_ACCESS_KEY=testsecret S3_KEY_PREFIX=vm-events S3_DAILY_PREFIX=vm-daily octoflow-rs"
    )
    s3get = "curl -sf --aws-sigv4 aws:amz:us-east-1:s3 --user testkey:testsecret http://127.0.0.1:9000/octoflow"

    def write_daily():
      out = machine.succeed(f"{rs} compact --day {day0}")
      # a delivery that came twice is stored once: the job finds no id twice
      assert "daily=written" in out and "duplicates=0" in out and "key=vm-daily/" in out, out

    def daily_file():
      """The daily file of the test day as it is in the bucket, for a query."""
      machine.succeed(f"{s3get}/vm-daily/{day0}.parquet -o /tmp/daily.parquet")
      return "'/tmp/daily.parquet'"

    def pr_events():
      return machine.succeed(
        "(timeout 3 curl -sN 'http://127.0.0.1:8191/events/pr/111/7?last=100&payload=none' || true) | grep -c '^id:' || true"
      ).strip()

    with subtest("the daily file is written, and its unit runs in its sandbox"):
      # every delivery of the test is packed: a segment closes after 2 seconds
      machine.wait_until_succeeds("test $(ls /var/lib/octoflow-rs/wal | wc -l) = 1 && test $(stat -c %s /var/lib/octoflow-rs/wal/*) = 8", timeout=30)
      machine.succeed("systemctl start octoflow-rs-compact.service")
      yesterday = machine.succeed("date -u -d yesterday +%F").strip()
      # this run, not one of the timer before it
      run = machine.succeed("systemctl show -p InvocationID --value octoflow-rs-compact.service").strip()
      out = machine.succeed(f"journalctl _SYSTEMD_INVOCATION_ID={run} -o cat | grep '^compact {yesterday}:'")
      assert "daily=none" in out, f"yesterday has no event: {out}"
      # the timer runs the unit, and the unit has the two prefixes
      machine.succeed("systemctl is-active octoflow-rs-compact.timer")
      timer = machine.succeed("systemctl show octoflow-rs-compact.timer -p Unit -p Persistent -p TimersCalendar")
      assert "Unit=octoflow-rs-compact.service" in timer and "Persistent=yes" in timer and "03:00:00 UTC" in timer, timer
      env = machine.succeed("systemctl show octoflow-rs-compact -p Environment --value").split()
      assert "S3_KEY_PREFIX=vm-events" in env and "S3_DAILY_PREFIX=vm-daily" in env, env
      # the delivery through nginx is in a packed object of the bucket,
      # and so is the event that the wipe below must leave there
      machine.wait_until_succeeds(
        "rm -f /tmp/packed-*.parquet; n=0; "
        + "for key in $(" + s3get + "'?list-type=2&prefix=vm-events/' | grep -o 'vm-events/[^<]*parquet'); do "
        + "n=$((n+1)); " + s3get + "/$key -o /tmp/packed-$n.parquet || exit 1; done; "
        + "test \"$(duckdb -noheader -list -c \"select count(*) from read_parquet('/tmp/packed-*.parquet', union_by_name=true) where id in ('vm-nginx', 'vm-big')\")\" = 2",
        timeout=60,
      )
      write_daily()
      files = daily_file()
      rows = machine.succeed(f"duckdb -noheader -list -c \"select count(*), count(distinct id), count(*) filter (where repository = 'numtide/x'), count(*) filter (where id = 'vm-1'), count(*) filter (where id = 'vm-nginx') from {files}\"").strip().split("|")
      assert rows[0] == rows[1] and int(rows[2]) >= 3 and rows[3] == "1" and rows[4] == "1", f"daily file: {rows}"

    with subtest("a wipe takes a pull request off the disk, the bucket and the stream"):
      before = pr_events()
      assert int(before) >= 3, f"pull request 7 has {before} events in the readers"
      out = machine.succeed(f"{rs} wipe --repo 111 --pr 7 --dry-run")
      assert f"wipe: {before} events" in out, out
      assert pr_events() == before
      machine.succeed(f"{rs} wipe --repo 111 --pr 7")
      machine.wait_until_succeeds(
        # the reader answered, and it has no event of the pull request
        "out=$(timeout 3 curl -sN 'http://127.0.0.1:8191/events/pr/111/7?last=100&payload=none' || true); "
        "echo \"$out\" | grep -q '^event: connected' && test $(echo \"$out\" | grep -c '^id:') = 0",
        timeout=30,
      )
      # the wipe wrote the daily file again
      files = daily_file()
      left = machine.succeed(f"duckdb -noheader -list -c \"select count(*) filter (where event like 'pull_request%'), count(*) from {files}\"").strip().split("|")
      assert left[0] == "0" and int(left[1]) >= 1, f"the daily file has {left[0]} events of the pull request, of {left[1]} events"
      # the files in the bucket are the wiped ones
      machine.succeed("mkdir /tmp/rs-restore")
      out = machine.succeed(f"{rs} restore --data-dir /tmp/rs-restore")
      assert "restore: 0 files" not in out, out
      left = machine.succeed("duckdb -noheader -list -c \"select count(*) filter (where event like 'pull_request%'), count(*) filter (where id = 'vm-big') from read_parquet('/tmp/rs-restore/parquet/*.parquet', union_by_name = true)\"").strip().split("|")
      assert left[0] == "0", f"the bucket still has {left[0]} events of the pull request"
      assert left[1] == "1", f"the bucket has the other event {left[1]} times"
      # the other events are still there
      machine.succeed("(timeout 3 curl -sN 'http://127.0.0.1:8191/events/type/push?last=5&payload=none' || true) | grep -q '\"id\":\"vm-big\"'")

    with subtest("the read server stops at once with a client connected"):
      machine.succeed("curl -sN http://127.0.0.1:8191/events >/dev/null 2>&1 &")
      machine.wait_until_succeeds("curl -sf http://127.0.0.1:8191/stats | grep -c '\"total_clients\":1'")
      machine.succeed("timeout 10 systemctl stop octoflow-rs-serve")
      machine.fail("systemctl is-failed octoflow-rs-serve")
      machine.succeed("systemctl start octoflow-rs-serve")
      machine.wait_for_open_port(8191)

    def next_sequence():
      return int(machine.succeed("curl -sf http://127.0.0.1:9190/metrics | grep '^octoflow_wal_next_sequence ' | cut -d' ' -f2").strip())

    def stored(delivery):
      return "(timeout 3 curl -sN 'http://127.0.0.1:8191/events?last=200&payload=none' || true) | grep -q '\"id\":\"" + delivery + "\"'"

    with subtest("two readers: the same sequences, a memory limit each, and one answers all through a deploy"):
      machine.wait_for_unit("octoflow-rs-serve-2.service")
      machine.wait_for_open_port(8192)
      seen = [
        machine.succeed(f"(timeout 3 curl -sN 'http://127.0.0.1:{port}/events?last=100&payload=none' || true) | grep -E '^(id|data): ' | md5sum").strip()
        for port in (8191, 8192)
      ]
      assert seen[0] == seen[1], f"the two readers differ: {seen}"
      assert not seen[0].startswith("d41d8cd98f00b204e9800998ecf8427e"), "the readers sent no event"
      for unit in ["octoflow-rs-serve", "octoflow-rs-serve-2"]:
        limits = machine.succeed(f"systemctl show {unit} -p MemoryMax -p MemorySwapMax -p Type").split()
        assert sorted(limits) == ["MemoryMax=1073741824", "MemorySwapMax=0", "Type=notify"], f"{unit}: {limits}"
      def switch_with_a_reader_up(system, title, ask):
        """Switches to a system as a deploy does. `ask` is a request that must get an answer at each moment."""
        machine.succeed(
          "rm -f /tmp/reader-gap; (while true; do "
          f"{ask} || date +%s.%N >> /tmp/reader-gap; "
          "sleep 0.005; done) >/dev/null 2>&1 & echo $! > /tmp/reader-loop.pid"
        )
        machine.succeed(f"{system}/bin/switch-to-configuration test >&2")
        machine.wait_until_succeeds(
          f"curl -sf http://127.0.0.1:8191/site | jq -e '.title == \"{title}\"' && curl -sf http://127.0.0.1:8192/site | jq -e '.title == \"{title}\"'",
          timeout=30,
        )
        machine.succeed("sleep 1; kill $(cat /tmp/reader-loop.pid)")
        machine.fail("test -s /tmp/reader-gap")
        # the second reader stops only after the first one, the new process,
        # has its index and its port: the line that it logs then
        listening = machine.succeed("journalctl -u octoflow-rs-serve -o short-monotonic --no-pager | grep 'serve: listening' | tail -1 | grep -oE '[0-9]+\.[0-9]+' | head -1").strip()
        first_up = int(float(listening) * 1000000)
        second_down = int(machine.succeed("systemctl show octoflow-rs-serve-2 -p InactiveEnterTimestampMonotonic --value"))
        assert second_down >= first_up, f"the second reader stopped at {second_down}, before the first one listened at {first_up}"
        machine.wait_for_open_port(8192)

      one_of_two = "curl -sf -m 1 http://127.0.0.1:8191/health >/dev/null || curl -sf -m 1 http://127.0.0.1:8192/health >/dev/null"
      parent = machine.succeed("readlink -f /run/current-system").strip()
      socket_up = machine.succeed("systemctl show octoflow-rs-ingest.socket -p ActiveEnterTimestampMonotonic --value")
      receiver = machine.succeed("systemctl show octoflow-rs-ingest -p MainPID --value")
      # deliveries all through the deploy, 10 in a second
      machine.succeed(
        "rm -f /tmp/roll.codes; (for i in $(seq 1 60); do "
        "curl -s -o /dev/null -w '%{http_code}\\n' -X POST http://127.0.0.1/webhook -H 'Host: octoflow.test' "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: pull_request' "
        f"-H \"X-GitHub-Delivery: vm-roll-$i\" -H 'X-Hub-Signature-256: sha256={sig}' "
        "--data-binary @/tmp/payload.json >> /tmp/roll.codes; sleep 0.1; done; touch /tmp/roll-deliveries-done) >/dev/null 2>&1 &"
      )
      # a deploy that changes what the receiver and both readers run with
      switch_with_a_reader_up(f"{parent}/specialisation/roll", "Octoflow rolled", one_of_two)
      # the receiver is a new process, and its socket never closed
      assert machine.succeed("systemctl show octoflow-rs-ingest -p MainPID --value") != receiver, "the receiver did not start again"
      assert machine.succeed("systemctl show octoflow-rs-ingest.socket -p ActiveEnterTimestampMonotonic --value") == socket_up, "the socket of the receiver closed"
      machine.wait_until_succeeds("test -e /tmp/roll-deliveries-done", timeout=60)
      # GitHub got its answer each time, and the readers have all 60
      codes = machine.succeed("sort /tmp/roll.codes | uniq -c").split()
      assert codes == ["60", "200"], f"answers to GitHub during the deploy: {codes}"
      machine.wait_until_succeeds(
        "test $((timeout 3 curl -sN 'http://127.0.0.1:8191/events?last=200&payload=none' || true) | grep -c '\"id\":\"vm-roll-') = 60",
        timeout=30,
      )

    with subtest("a deploy back to the system before rolls the readers the same way"):
      switch_with_a_reader_up(parent, "Octoflow", one_of_two)

    with subtest("nginx sends the reads to the two readers, and a client sees no deploy"):
      site = "curl -sf -m 2 -H 'Host: octoflow.test' http://127.0.0.1/site"
      machine.succeed(f"{site} | jq -e '.title == \"Octoflow\"'")
      # requests through nginx all the time, below its rate limit of 10 in
      # a second for one address
      through = "sleep 0.15; curl -sf -m 2 -H 'Host: octoflow.test' http://127.0.0.1/health >/dev/null"
      out = machine.succeed("(timeout 3 curl -sN -H 'Host: octoflow.test' 'http://127.0.0.1/events?last=5&payload=none' || true)")
      assert out.count("\nid: ") == 5, out
      # A client that comes back with an id that this data directory never
      # gave, far below its first sequence or far above its last one, gets
      # the live end, not all that is stored.
      for foreign in ("7", "999998", "99999999999"):
        machine.succeed(
          f"rm -f /tmp/foreign; (timeout 6 curl -sN -H 'Host: octoflow.test' -H 'Last-Event-ID: {foreign}' "
          "'http://127.0.0.1/events?payload=none' > /tmp/foreign 2>/dev/null || true) >/dev/null 2>&1 &"
        )
        machine.wait_until_succeeds("grep -q '\"reset\":true' /tmp/foreign", timeout=10)
        assert through_nginx(f"vm-foreign-{foreign}") == "200"
        machine.wait_until_succeeds(f"grep -q '\"id\":\"vm-foreign-{foreign}\"' /tmp/foreign", timeout=10)
        machine.succeed("sleep 6")
        got = machine.succeed("grep -c '^id: ' /tmp/foreign").strip()
        assert got == "1", f"Last-Event-ID {foreign}: {got} events, and 1 came after it connected"
      # an id that is a place in the history goes on from there
      last = int(machine.succeed("curl -sf http://127.0.0.1:8191/stats | jq .last_sequence").strip())
      out = machine.succeed(f"(timeout 3 curl -sN -H 'Host: octoflow.test' -H 'Last-Event-ID: {last - 3}' 'http://127.0.0.1/events?payload=none' || true)")
      assert '"reset"' not in out and out.count("\nid: ") == 3, out
      # An id a little after the last event is from the other reader, when
      # this one is some records behind: the stream waits for what comes
      # after it, and sends nothing a second time.
      out = machine.succeed(f"(timeout 3 curl -sN -H 'Host: octoflow.test' -H 'Last-Event-ID: {last + 5}' 'http://127.0.0.1/events?payload=none' || true)")
      assert '"reset"' not in out and f'"after":{last + 5}' in out and out.count("\nid: ") == 0, out
      # A client with a stream through nginx, as a browser: when the stream
      # ends, it comes back with the last id that it has. It writes the id
      # of each whole frame.
      start = int(machine.succeed("curl -sf http://127.0.0.1:8191/stats | jq .last_sequence").strip())
      machine.succeed(
        f"rm -f /tmp/resume.ids /tmp/resume-done; (last={start}; end=$(( $(date +%s) + 25 )); "
        "while [ $(date +%s) -lt $end ]; do "
        "(timeout 2 curl -sN -H 'Host: octoflow.test' -H \"Last-Event-ID: $last\" 'http://127.0.0.1/events?payload=none' || true) "
        "| awk '/^id: /{id=$2} /^$/{if (id != \"\") {print id; id=\"\"}}' >> /tmp/resume.ids; "
        "new=$(tail -n 1 /tmp/resume.ids); [ -n \"$new\" ] && last=$new; sleep 0.2; "
        "done; touch /tmp/resume-done) >/dev/null 2>&1 &"
      )
      machine.succeed(
        "(for i in $(seq 1 60); do "
        "curl -s -o /dev/null -X POST http://127.0.0.1/webhook -H 'Host: octoflow.test' "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: pull_request' "
        f"-H \"X-GitHub-Delivery: vm-resume-$i\" -H 'X-Hub-Signature-256: sha256={sig}' "
        "--data-binary @/tmp/payload.json; sleep 0.1; done) >/dev/null 2>&1 &"
      )
      # a deploy that changes the readers, while nginx sends them the reads
      switch_with_a_reader_up(f"{parent}/specialisation/readsRolled", "Octoflow reads", through)
      machine.succeed(f"{site} | jq -e '.title == \"Octoflow reads\"'")
      # the client has each of the 60 events once and in order, from two
      # readers that started again under it
      machine.wait_until_succeeds("test -e /tmp/resume-done", timeout=60)
      ids = [int(line) for line in machine.succeed("cat /tmp/resume.ids").split()]
      assert ids == list(range(start + 1, start + 61)), f"after {start} the client got {ids}"
      # with one reader down, each request gets the other one
      machine.succeed("systemctl stop octoflow-rs-serve")
      for _ in range(6):
        machine.succeed("curl -sf -m 2 -H 'Host: octoflow.test' http://127.0.0.1/health")
      machine.succeed("systemctl start octoflow-rs-serve")
      machine.wait_for_open_port(8191)

    with subtest("a route is an Atom feed for every origin, and nginx keeps it for a minute"):
      import xml.etree.ElementTree as ET
      atom = "{http://www.w3.org/2005/Atom}"
      ask = "curl -s -H 'Host: octoflow.test' -H 'Origin: https://other.example'"
      url = "'http://127.0.0.1/feed/pr/numtide/x/7?last=5'"
      def text(node, name):
        value = node.findtext(f"{atom}{name}")
        assert value is not None, name
        return value
      def counted(result):
        return sum(
          int(float(line.split()[-1]))
          for port in (9191, 9193)
          for line in machine.succeed(f"curl -sf http://127.0.0.1:{port}/metrics").splitlines()
          if line.startswith("octoflow_feed_requests_total{") and f'result="{result}"' in line
        )
      def head_of(args):
        return machine.succeed(f"{ask} -o /dev/null -D - {args}").lower()
      before = counted("built")
      feed = ET.fromstring(machine.succeed(f"{ask} -f {url}"))
      entries = feed.findall(f"{atom}entry")
      assert len(entries) == 5, len(entries)
      assert text(feed, "id") == "http://octoflow.test/feed/pr/numtide/x/7?last=5"
      assert text(feed, "title") == "Octoflow reads: numtide/x pull request #7"
      for entry in entries:
        assert text(entry, "title") == "PR #7 opened by zimbatm", text(entry, "title")
        assert text(entry, "id").startswith("urn:octoflow:delivery:vm-"), text(entry, "id")
      # the same document for the next readers: one of the two readers
      # built it once
      for _ in range(4):
        machine.succeed(f"{ask} -f -o /dev/null {url}")
      assert counted("built") == before + 1, f"{counted('built') - before} feeds were built for 5 requests"
      head = head_of(f"-f {url}")
      for line in ["content-type: application/atom+xml; charset=utf-8", "access-control-allow-origin: *", "access-control-expose-headers: etag", "cache-control: public, max-age=0, s-maxage=60", "vary: accept-encoding"]:
        assert line in head, head
      # as the reader sent it: a weak tag, and the hash of the document
      etag = "W/" + [line.split(": ", 1)[1].strip() for line in head.splitlines() if line.startswith("etag: ")][0][2:]
      assert etag.startswith("W/\"") and len(etag) == 36, etag
      # a reader that has the document gets no body, and a page of another
      # site may read that answer too
      head = head_of(f"-H 'If-None-Match: {etag}' {url}")
      assert head.startswith("http/1.1 304") and "access-control-allow-origin: *" in head and "vary: accept-encoding" in head, head
      # the same question to a reader itself: it answers from what it
      # kept for the address, and builds nothing
      built, kept = counted("built") + counted("unchanged"), counted("not_modified")
      for port in (8191, 8192):
        head = machine.succeed(
          f"curl -s -o /dev/null -D - -H 'Host: octoflow.test' -H 'If-None-Match: {etag}' 'http://127.0.0.1:{port}/feed/pr/numtide/x/7?last=5'"
        ).lower()
        assert head.startswith("http/1.1 304") and f"etag: {etag.lower()}" in head, head
      # the reader that did not build it for nginx builds it once, to
      # know that its document is the same: the same ETag from both
      assert counted("built") + counted("unchanged") == built + 1
      assert counted("not_modified") == kept + 1
      # no search engine: the answer says so, and robots.txt keeps
      # crawlers off the API and lets feed readers read the feeds
      head = head_of(f"-f {url}")
      assert "x-robots-tag: noindex" in head and head.count("vary: accept-encoding") == 1, head
      robots = machine.succeed(f"{ask} -f http://127.0.0.1/robots.txt")
      assert "Disallow: /events\n" in robots and "Disallow: /feed" not in robots, robots
      # a HEAD request has the headers and no body
      head = machine.succeed(f"{ask} -f -I {url}").lower()
      assert head.startswith("http/1.1 200") and f"etag: {etag.lower()}" in head, head
      # compressed for a reader that asks for it, under the same tag, and
      # that reader gets the same tag with a 304
      head = head_of(f"-f -H 'Accept-Encoding: gzip' {url}")
      assert "content-encoding: gzip" in head and "vary: accept-encoding" in head and f"etag: {etag.lower()}" in head, head
      head = head_of(f"-H 'Accept-Encoding: gzip' -H 'If-None-Match: {etag}' {url}")
      assert head.startswith("http/1.1 304") and f"etag: {etag.lower()}" in head, head
      # another form of the address is sent to the one form
      head = head_of("'http://127.0.0.1/feed/pr/numtide/x/7?last=05'")
      assert head.startswith("http/1.1 308") and "location: /feed/pr/numtide/x/7?last=5" in head, head
      # a page that sets a header makes the browser ask first: for a feed
      # and for a stream
      for path in ["/feed/repo/numtide/x", "/events"]:
        head = head_of(
          "-X OPTIONS -H 'Access-Control-Request-Method: GET' "
          f"-H 'Access-Control-Request-Headers: if-none-match,last-event-id' 'http://127.0.0.1{path}'"
        )
        assert head.startswith("http/1.1 204") and "access-control-allow-origin: *" in head and "access-control-allow-headers: *" in head, head
      # an error is for every origin too, and nginx does not keep it: each
      # one comes from a reader
      for refused, status in [("/feed/repo/no/such", 404), ("/feed?nocache=1", 400)]:
        for _ in range(2):
          head = head_of(f"'http://127.0.0.1{refused}'")
          assert head.startswith(f"http/1.1 {status}") and "access-control-allow-origin: *" in head, head
      # the landing page asks the server whether it has feeds
      machine.succeed(f"{ask} -f http://127.0.0.1/site | jq -e '.feeds == true'")
      # The page comes with a policy that lets only its own script run.
      # The hash is made again here, from the page as nginx serves it.
      import base64, hashlib, re
      page = machine.succeed(f"{ask} -f http://127.0.0.1/")
      scripts = re.findall(r"<script>(.*?)</script>", page, re.S)
      assert len(scripts) == 1, f"the page has {len(scripts)} scripts"
      digest = base64.b64encode(hashlib.sha256(scripts[0].encode()).digest()).decode()
      head = machine.succeed(f"{ask} -o /dev/null -D - http://127.0.0.1/")
      assert f"script-src 'sha256-{digest}';" in head, f"the policy does not name the script: {digest}\n{head}"
      for line in ["default-src 'none'", "frame-ancestors 'none'", "X-Content-Type-Options: nosniff", "Referrer-Policy: no-referrer", "Strict-Transport-Security: max-age="]:
        assert line in head, f"no {line} in {head}"
      # only the page: an answer of the API has no policy of a page
      assert "content-security-policy" not in head_of("http://127.0.0.1/site")
      # the feeds of the site, for the import of a feed reader
      opml = ET.fromstring(machine.succeed(f"{ask} -f http://127.0.0.1/feeds.opml"))
      urls = [o.get("xmlUrl") for o in opml.iter("outline")]
      assert urls[0] == "http://octoflow.test/feed/repo/111" and len(urls) == 5, urls
      # the VM has no name service: the address of the feed, on this host
      assert urls[2] == "http://octoflow.test/feed/repo/111?type=pull_request&action=merged", urls[2]
      merged = ET.fromstring(machine.succeed(f"{ask} -f '{urls[2].replace('octoflow.test', '127.0.0.1')}'"))
      assert text(merged, "title") == "Octoflow reads: repository 111 (pull_request, merged)"
      assert not merged.findall(f"{atom}entry")

    with subtest("after a power loss the events that were packed are there, and no sequence is used again"):
      machine.wait_for_open_port(9190)
      assert through_nginx("vm-packed") == "200"
      # packed, so on the disk: a segment closes after 2 seconds
      machine.wait_until_succeeds("test $(ls /var/lib/octoflow-rs/wal | wc -l) = 1 && test $(stat -c %s /var/lib/octoflow-rs/wal/*) = 8", timeout=30)
      machine.wait_until_succeeds(stored("vm-packed"), timeout=30)
      # a receiver that packs nothing for an hour: the next delivery
      # stays in the log until the power is cut
      machine.succeed(f"{parent}/specialisation/slowPack/bin/switch-to-configuration test >&2")
      machine.wait_until_succeeds("systemctl show octoflow-rs-ingest -p Environment --value | grep -q OCTOFLOW_ROTATE_SECS=3600", timeout=30)
      machine.wait_for_open_port(9190)
      # the switch also gives the readers the title of that system: both
      # are back before the next step asks them
      machine.wait_until_succeeds(
        "curl -sf http://127.0.0.1:8191/site | jq -e '.title == \"Octoflow\"' && curl -sf http://127.0.0.1:8192/site | jq -e '.title == \"Octoflow\"'",
        timeout=60,
      )
      packed = machine.succeed("ls /var/lib/octoflow-rs/parquet | wc -l").strip()
      before = next_sequence()
      # in the log only, and the kernel has not written it yet. A client
      # saw it, with its sequence.
      assert through_nginx("vm-not-written") == "200"
      machine.wait_until_succeeds(stored("vm-not-written"), timeout=10)
      seen = int(machine.succeed("(timeout 3 curl -sN 'http://127.0.0.1:8191/events?last=1&payload=none' || true) | grep '^id: ' | tail -1 | cut -c5-").strip())
      assert seen == before, f"the client saw {seen}, the receiver gave {before}"
      # the event is still in the log, and in no packed file
      machine.succeed("test $(stat -c %s /var/lib/octoflow-rs/wal/* | sort -n | tail -n 1) -gt 8")
      assert machine.succeed("ls /var/lib/octoflow-rs/parquet | wc -l").strip() == packed, "the receiver packed the event before the power was cut"
      machine.crash()
      machine.start()
      for unit in ["octoflow-rs-ingest", "octoflow-rs-serve", "nginx"]:
        machine.wait_for_unit(unit + ".service")
      machine.wait_for_open_port(8191)
      machine.wait_for_open_port(9190)
      after = next_sequence()
      assert after >= before + 1000000, f"the sequence went from {before} to {after}: a sequence that a client saw could name another event"
      machine.wait_until_succeeds(stored("vm-packed"), timeout=30)
      # the receiver takes deliveries again, and a reader follows it
      assert through_nginx("vm-after-crash") == "200"
      machine.wait_until_succeeds(stored("vm-after-crash"), timeout=30)
      failed = machine.succeed("systemctl list-units 'octoflow-rs-*' --state=failed --no-legend | wc -l").strip()
      assert failed == "0", "a unit failed after the power loss"

    def archive_metric(name):
      return int(machine.succeed(f"curl -sf http://127.0.0.1:9192/metrics | awk '/^octoflow_archive_{name} /{{v=$2}} END{{print v+0}}'").strip())

    with subtest("the units go on when the owner of the data directory is set back"):
      machine.wait_for_unit("octoflow-rs-archive.service")
      machine.wait_until_succeeds("curl -sf http://127.0.0.1:9192/metrics | grep >/dev/null '^octoflow_archive_files_waiting 0'", timeout=60)
      failures = archive_metric("failures_total")
      # what a tool that keeps the directory across boots does at each
      # activation, while the units run
      machine.succeed("chown root:root /var/lib/private/octoflow-rs && chmod 755 /var/lib/private/octoflow-rs")
      uploaded = archive_metric("files_uploaded_total")
      assert through_nginx("vm-owner") == "200"
      machine.wait_until_succeeds(stored("vm-owner"), timeout=30)
      machine.wait_until_succeeds(
        f"test $(curl -sf http://127.0.0.1:9192/metrics | awk '/^octoflow_archive_files_uploaded_total /{{print $2}}') -gt {uploaded} "
        "&& curl -sf http://127.0.0.1:9192/metrics | grep >/dev/null '^octoflow_archive_files_waiting 0'",
        timeout=60,
      )
      assert archive_metric("failures_total") == failures, "the backup failed after the owner of the data directory changed"
      write_daily()

    with subtest("an import puts a history into the room below the first event, while the units run"):
      # An archive of the days before: the events of the daily files of
      # this test, a day earlier and under other ids. The test can run
      # over midnight, and then it has two days.
      write_daily()
      files = daily_file()
      machine.succeed(
        "duckdb -c \"copy (select * replace (id || '-old' as id, (received_at - interval 2 day)::timestamp_ms as received_at) "
        f"from {files} order by received_at) to '/tmp/history.parquet' (format parquet, compression zstd)\""
      )
      count = int(machine.succeed("duckdb -noheader -list -c \"select count(*) from '/tmp/history.parquet'\"").strip())
      assert count > 100, f"the history has {count} events"
      before = next_sequence()
      pids = machine.succeed("systemctl show octoflow-rs-ingest octoflow-rs-serve octoflow-rs-serve-2 octoflow-rs-archive -p MainPID --value")
      out = machine.succeed(f"{rs} import /tmp/history.parquet")
      assert f"{count} events are in place" in out, out
      # the receiver, the readers and the backup are the same processes,
      # and the receiver is where it was
      assert machine.succeed("systemctl show octoflow-rs-ingest octoflow-rs-serve octoflow-rs-serve-2 octoflow-rs-archive -p MainPID --value") == pids
      assert next_sequence() == before
      # both readers have the history without a restart: its sequences
      # end right before the first event that was there, with no hole
      for port in (8191, 8192):
        machine.wait_until_succeeds(
          f"test $((timeout 3 curl -sN 'http://127.0.0.1:{port}/events?since=2000-01-01T00:00:00Z&payload=none' || true) | grep -c -- '-old\"') = {count}",
          timeout=60,
        )
      out = machine.succeed("(timeout 3 curl -sN 'http://127.0.0.1:8191/events?since=2000-01-01T00:00:00Z&payload=none' || true)")
      ids = [int(line[4:]) for line in out.splitlines() if line.startswith("id: ")]
      assert ids[:count] == list(range(1000000 - count, 1000000)), ids[:5]
      assert ids[count] >= 1000000, ids[count]
      assert ids == sorted(ids) and len(ids) == len(set(ids))
      # a delivery after it is stored and packed as before
      assert through_nginx("vm-after-import") == "200"
      machine.wait_until_succeeds(stored("vm-after-import"), timeout=30)
      machine.wait_until_succeeds("test $(ls /var/lib/octoflow-rs/wal | wc -l) = 1 && test $(stat -c %s /var/lib/octoflow-rs/wal/*) = 8", timeout=30)
      # the backup begins again and sends every file; a host that lost
      # its disk gets from the bucket exactly the files that this one has
      machine.wait_until_succeeds("curl -sf http://127.0.0.1:9192/metrics | grep >/dev/null '^octoflow_archive_files_waiting 0'", timeout=120)
      machine.succeed(f"{rs} restore --data-dir /tmp/restored >&2")
      here = machine.succeed("ls /var/lib/octoflow-rs/parquet")
      there = machine.succeed("ls /tmp/restored/parquet")
      assert set(here.split()) <= set(there.split()) and len(here.split()) > 3, f"on the disk:\n{here}\nin the bucket:\n{there}"
      # a second run finds nothing to add
      out = machine.succeed(f"{rs} import /tmp/history.parquet")
      assert "nothing changed" in out, out
      failed = machine.succeed("systemctl list-units 'octoflow-rs-*' --state=failed --no-legend | wc -l").strip()
      assert failed == "0", "a unit failed after the import"

    with subtest("a stop in the middle of a start is a clean stop, and leaves no sequence out"):
      machine.wait_until_succeeds("curl -sf http://127.0.0.1:9190/metrics | grep -q '^octoflow_wal_next_sequence '", timeout=30)
      before = next_sequence()
      # A second restart meets the receiver in its start, as a deploy can.
      # The moment is short, so the delay goes through a range. systemd
      # counts the starts of a unit; that count is set back each time.
      for ms in range(0, 150, 5):
        machine.succeed(
          "systemctl reset-failed octoflow-rs-ingest.service octoflow-rs-ingest.socket 2>/dev/null; "
          f"systemctl restart octoflow-rs-ingest.service; sleep {ms / 1000}; systemctl restart octoflow-rs-ingest.service"
        )
        machine.wait_until_succeeds("curl -sf http://127.0.0.1:9190/metrics | grep -q '^octoflow_wal_next_sequence '", timeout=30)
        after = next_sequence()
        assert after == before, f"the next sequence went from {before} to {after} with no delivery, with a second restart {ms} ms after the first"

    with subtest("the receiver starts again under deliveries, and GitHub gets no refusal"):
      machine.succeed(
        "rm -f /tmp/first.codes; (for i in $(seq 1 40); do "
        "curl -s -o /dev/null -w '%{http_code}\\n' -X POST http://127.0.0.1/webhook -H 'Host: octoflow.test' "
        "-H 'Content-Type: application/json' -H 'X-GitHub-Event: pull_request' "
        f"-H \"X-GitHub-Delivery: vm-first-$i\" -H 'X-Hub-Signature-256: sha256={sig}' "
        "--data-binary @/tmp/payload.json >> /tmp/first.codes; sleep 0.1; done; touch /tmp/first-done) >/dev/null 2>&1 &"
      )
      machine.succeed("sleep 1; systemctl restart octoflow-rs-ingest.service")
      machine.wait_until_succeeds("test -e /tmp/first-done", timeout=60)
      codes = machine.succeed("sort /tmp/first.codes | uniq -c").split()
      assert codes == ["40", "200"], f"answers to GitHub while the receiver started again: {codes}"
      machine.wait_until_succeeds(
        "test $((timeout 3 curl -sN 'http://127.0.0.1:8191/events?last=200&payload=none' || true) | grep -c '\"id\":\"vm-first-') = 40",
        timeout=30,
      )
      # a delivery that arrives while the receiver is down waits for it
      machine.succeed("systemctl stop octoflow-rs-ingest.service")
      assert through_nginx("vm-waits") == "200"
      machine.succeed("systemctl is-active octoflow-rs-ingest.service")
      # the receiver is down with its socket: GitHub gets the error
      machine.succeed("systemctl stop octoflow-rs-ingest.socket octoflow-rs-ingest.service")
      assert through_nginx("vm-receiver-down") == "502"
      machine.succeed("systemctl start octoflow-rs-ingest.socket octoflow-rs-ingest.service")
      assert through_nginx("vm-again") == "200"
      machine.wait_until_succeeds(stored("vm-again"), timeout=30)
      # nothing of the system before: no copy of a delivery in nginx, and
      # no unit of a Go service or of NATS
      conf = machine.succeed("cat /etc/nginx/nginx.conf")
      assert "proxy_pass http://127.0.0.1:8190" in conf and "mirror" not in conf and "octoflow-shadow" not in conf
      units = machine.succeed("systemctl list-unit-files --no-legend 'octoflow*' 'nats*' 'prometheus-nats*' | awk '{print $1}' | sort").split()
      assert units == [
        "octoflow-rs-archive.service",
        "octoflow-rs-compact.service",
        "octoflow-rs-compact.timer",
        "octoflow-rs-ingest.service",
        "octoflow-rs-ingest.socket",
        "octoflow-rs-serve-2.service",
        "octoflow-rs-serve.service",
      ], units
      failed = machine.succeed("systemctl list-units --state=failed --no-legend | wc -l").strip()
      assert failed == "0", machine.succeed("systemctl list-units --state=failed --no-legend")
  '';
}
