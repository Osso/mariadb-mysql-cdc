use sha2::{Digest, Sha256};
use std::fs;
use std::io::Write;
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

const SOURCE_IMAGE: &str = "mariadb:11.8.8";
const TARGET_IMAGE: &str = "mysql:8.4.11";
const ROOT_PASSWORD: &str = "zero-ddl-native-root-only";
const SOURCE_PASSWORD: &str = "zero-ddl-native-source-only";
const TARGET_PASSWORD: &str = "cdc-stream-password";
const SOURCE_IDENTITY: &str = "zero-ddl-position-native";
const CHECKPOINT_NAME: &str = "stream-binlog:zero-ddl-position-native";

struct Container {
    id: String,
    client: &'static str,
}

impl Container {
    fn start(
        image: &str,
        name: &str,
        env_args: &[&str],
        mount_args: &[String],
        command_args: &[&str],
    ) -> Self {
        let mut args = vec![
            "run".to_owned(),
            "--detach".to_owned(),
            "--pull=never".to_owned(),
            "--name".to_owned(),
            name.to_owned(),
            "--publish".to_owned(),
            "127.0.0.1::3306".to_owned(),
            "--network=bridge".to_owned(),
            "--tmpfs=/var/lib/mysql:rw,size=768m".to_owned(),
        ];
        args.extend(env_args.iter().map(|arg| (*arg).to_owned()));
        args.extend(mount_args.iter().cloned());
        args.push(image.to_owned());
        args.extend(command_args.iter().map(|arg| (*arg).to_owned()));
        let output = Command::new("docker")
            .args(&args)
            .output()
            .expect("start disposable container");
        assert!(
            output.status.success(),
            "start disposable {image}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        let id = String::from_utf8(output.stdout).expect("container id");
        let client = if image.starts_with("mariadb:") {
            "mariadb"
        } else {
            "mysql"
        };
        let container = Self {
            id: id.trim().to_owned(),
            client,
        };
        container.wait_until_ready();
        container
    }

    fn port(&self) -> u16 {
        let output = docker(&["port", &self.id, "3306/tcp"]);
        assert!(output.status.success(), "read mapped port");
        let mapping = String::from_utf8(output.stdout).expect("port mapping");
        mapping
            .trim()
            .rsplit(':')
            .next()
            .expect("mapped port")
            .parse()
            .expect("numeric mapped port")
    }

    fn wait_until_ready(&self) {
        let deadline = Instant::now() + Duration::from_secs(90);
        let mut last_error = String::new();
        while Instant::now() < deadline {
            let output = docker(&[
                "exec",
                "-e",
                &format!("MYSQL_PWD={ROOT_PASSWORD}"),
                &self.id,
                self.client,
                "--protocol=socket",
                "--user=root",
                "--batch",
                "--skip-column-names",
                "-e",
                "SELECT 1",
            ]);
            if output.status.success() {
                return;
            }
            last_error = String::from_utf8_lossy(&output.stderr).into_owned();
            thread::sleep(Duration::from_millis(500));
        }
        let logs = docker(&["logs", &self.id]);
        panic!(
            "disposable database {} did not become ready; last client error: {}; container logs: {}",
            self.id,
            last_error.trim(),
            String::from_utf8_lossy(&logs.stdout)
        );
    }

    fn sql(&self, user: &str, password: &str, sql: &str) -> String {
        let output = docker_with_input(
            &[
                "exec",
                "-i",
                "-e",
                &format!("MYSQL_PWD={password}"),
                &self.id,
                self.client,
                "--protocol=socket",
                "--user",
                user,
                "--batch",
                "--skip-column-names",
                "--default-character-set=utf8mb4",
                "--comments",
            ],
            sql,
        );
        assert!(
            output.status.success(),
            "SQL failed in disposable container {}:\n{}\nSQL:\n{}",
            self.id,
            String::from_utf8_lossy(&output.stderr),
            sql
        );
        String::from_utf8(output.stdout).expect("SQL output")
    }
}

impl Drop for Container {
    fn drop(&mut self) {
        let output = docker(&["rm", "--force", &self.id]);
        if !output.status.success() {
            eprintln!("could not remove disposable container {}", self.id);
        }
    }
}

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> Self {
        let nonce = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("system clock")
            .as_nanos();
        let path =
            std::env::temp_dir().join(format!("zero-ddl-position-{}-{nonce}", std::process::id()));
        fs::create_dir(&path).expect("create native CDC temporary directory");
        Self(path)
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!(
                "could not remove temporary directory {}: {error}",
                self.0.display()
            );
        }
    }
}

fn generate_tls_material(directory: &Path) -> PathBuf {
    let ca_key = directory.join("ca-key.pem");
    let ca_file = directory.join("ca.pem");
    let server_key = directory.join("server-key.pem");
    let csr = directory.join("server.csr");
    let cert = directory.join("server-cert.pem");
    let extensions = directory.join("server-ext.cnf");
    fs::write(
        &extensions,
        "subjectAltName=IP:127.0.0.1,DNS:localhost\\nextendedKeyUsage=serverAuth\\n",
    )
    .expect("write TLS certificate extensions");
    run_command(&[
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "2",
        "-subj",
        "/CN=zero-ddl-test-ca",
        "-keyout",
        ca_key.to_str().unwrap(),
        "-out",
        ca_file.to_str().unwrap(),
    ]);
    run_command(&[
        "req",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-subj",
        "/CN=127.0.0.1",
        "-keyout",
        server_key.to_str().unwrap(),
        "-out",
        csr.to_str().unwrap(),
    ]);
    run_command(&[
        "x509",
        "-req",
        "-in",
        csr.to_str().unwrap(),
        "-CA",
        ca_file.to_str().unwrap(),
        "-CAkey",
        ca_key.to_str().unwrap(),
        "-CAcreateserial",
        "-days",
        "2",
        "-extfile",
        extensions.to_str().unwrap(),
        "-out",
        cert.to_str().unwrap(),
    ]);
    for path in [&ca_file, &server_key, &cert] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o644))
            .expect("make TLS material readable inside the fixture containers");
    }
    ca_file
}

fn run_command(args: &[&str]) {
    let output = Command::new("openssl")
        .args(args)
        .output()
        .expect("run openssl for disposable TLS material");
    assert!(
        output.status.success(),
        "openssl {} failed: {}",
        args.first().unwrap_or(&""),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn docker(args: &[&str]) -> Output {
    Command::new("docker")
        .args(args)
        .output()
        .expect("run docker")
}

fn docker_with_input(args: &[&str], input: &str) -> Output {
    let mut child = Command::new("docker")
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("run docker SQL client");
    child
        .stdin
        .take()
        .expect("docker stdin")
        .write_all(input.as_bytes())
        .expect("write SQL to docker client");
    child
        .wait_with_output()
        .expect("wait for docker SQL client")
}

fn run_stream(
    source_port: u16,
    target_port: u16,
    ca_file: &Path,
    start_file: &str,
    start_position: u64,
    approval: Option<&str>,
) -> Child {
    run_stream_with_source_only_approval(
        source_port,
        target_port,
        ca_file,
        start_file,
        start_position,
        approval,
        None,
    )
}

fn run_stream_with_source_only_approval(
    source_port: u16,
    target_port: u16,
    ca_file: &Path,
    start_file: &str,
    start_position: u64,
    position_approval: Option<&str>,
    source_only_approval: Option<&str>,
) -> Child {
    let mut command = stream_command(
        source_port,
        target_port,
        ca_file,
        start_file,
        start_position,
    );
    if let Some(approval) = position_approval {
        command.env("CDC_APPROVED_DDL_POSITION_REPAIR", approval);
    }
    if let Some(approval) = source_only_approval {
        command.env("CDC_APPROVED_SOURCE_ONLY_CREATE_GROUP", approval);
    }
    command.spawn().expect("start actual stream-binlog process")
}

fn stream_command(
    source_port: u16,
    target_port: u16,
    ca_file: &Path,
    start_file: &str,
    start_position: u64,
) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_mariadb-mysql-cdc"));
    command
        .args([
            "stream-binlog",
            "--source-host",
            "127.0.0.1",
            "--source-port",
            &source_port.to_string(),
            "--source-user",
            "cdc_reader",
            "--source-password-env",
            "ZERO_DDL_SOURCE_PASSWORD",
            "--source-database",
            "zero_ddl_fixture",
            "--source-identity",
            SOURCE_IDENTITY,
            "--binlog-file",
            start_file,
            "--start-position",
            &start_position.to_string(),
            "--target-host",
            "127.0.0.1",
            "--target-port",
            &target_port.to_string(),
            "--target-user",
            "cdc_stream",
            "--target-password-env",
            "ZERO_DDL_TARGET_PASSWORD",
            "--target-database",
            "zero_ddl_fixture",
            "--target-tls-ca-file",
            ca_file.to_str().expect("CA file path"),
            "--max-reconnects",
            "0",
        ])
        .env("ZERO_DDL_SOURCE_PASSWORD", SOURCE_PASSWORD)
        .env("ZERO_DDL_TARGET_PASSWORD", TARGET_PASSWORD)
        .env_remove("CDC_APPROVED_DDL_POSITION_REPAIR")
        .env_remove("CDC_APPROVED_SOURCE_ONLY_CREATE_GROUP")
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    command
}

fn stop_running_stream(mut child: Child, duration: Duration, context: &str) -> Output {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if let Some(status) = child.try_wait().expect("poll stream-binlog") {
            let output = child
                .wait_with_output()
                .expect("collect stream-binlog output");
            panic!(
                "{context} exited before the barrier observation (status {status}); stdout: {}; stderr: {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
    child
        .kill()
        .expect("stop stream-binlog after barrier observation");
    child
        .wait_with_output()
        .expect("collect stopped stream-binlog output")
}

fn wait_for_pending_and_stop(
    child: Child,
    target: &Container,
    journal_query: &str,
    context: &str,
) -> (String, Output) {
    let mut child = child;
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let journal = target.sql("root", ROOT_PASSWORD, journal_query);
        if !journal.trim().is_empty() {
            let output = stop_running_stream(child, Duration::from_millis(500), context);
            return (journal, output);
        }
        if let Some(status) = child.try_wait().expect("poll stream-binlog") {
            let output = child
                .wait_with_output()
                .expect("collect exited stream-binlog output");
            panic!(
                "{context} exited before writing the journal (status {status}); stdout: {}; stderr: {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        if Instant::now() >= deadline {
            child
                .kill()
                .expect("stop stream-binlog after journal timeout");
            let output = child
                .wait_with_output()
                .expect("collect stream-binlog after journal timeout");
            panic!(
                "{context} did not write a pending journal row; last query result: {journal:?}; stdout: {}; stderr: {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
}

fn wait_for_process_exit(mut child: Child, duration: Duration, context: &str) -> Output {
    let deadline = Instant::now() + duration;
    while Instant::now() < deadline {
        if child.try_wait().expect("poll stream-binlog").is_some() {
            return child
                .wait_with_output()
                .expect("collect exited stream-binlog output");
        }
        thread::sleep(Duration::from_millis(50));
    }
    child.kill().expect("stop stream-binlog after exit timeout");
    let output = child
        .wait_with_output()
        .expect("collect stream-binlog after exit timeout");
    panic!(
        "{context} did not exit promptly; stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn approval_for_position(
    scoped_identity: &str,
    binlog_file: &str,
    checkpoint_position: u64,
    event_start: u64,
    event_end: u64,
    statement_hash: &str,
) -> String {
    let identity_hash = format!("{:x}", Sha256::digest(scoped_identity.as_bytes()));
    format!(
        "{identity_hash}:{binlog_file}:{checkpoint_position}:{event_start}:{event_end}:{statement_hash}"
    )
}

fn journal_rows(target: &Container) -> String {
    target.sql(
        "root",
        ROOT_PASSWORD,
        "SELECT source_identity,source_server_id,binlog_file,event_start_position,event_end_position,schema_name,raw_sql,transformation_version,COALESCE(generated_sql,'<null>'),canonical_ast,pre_state,expected_post_state,status FROM cdc.ddl_replay_journal ORDER BY event_start_position;",
    )
}

fn source_only_approval(
    position: &str,
    table: &str,
    write_events: usize,
    annotation_bytes: u64,
    xid_end: u64,
) -> String {
    format!(
        r#"{{"position":"{position}","table":"{table}","write_events":{write_events},"annotation_bytes":{annotation_bytes},"xid_end":{xid_end}}}"#
    )
}

fn wait_for_source_only_group_and_stop(
    mut child: Child,
    target: &Container,
    binlog_file: &str,
    xid_end: u64,
    context: &str,
) -> Output {
    let checkpoint_query = format!(
        "SELECT JSON_UNQUOTE(JSON_EXTRACT(checkpoint_json,'$.source_file')), JSON_EXTRACT(checkpoint_json,'$.source_position') FROM cdc.stream_checkpoint WHERE checkpoint_name='{CHECKPOINT_NAME}';"
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        let checkpoint = target.sql("root", ROOT_PASSWORD, &checkpoint_query);
        let checkpoint_fields: Vec<&str> = checkpoint.trim().split('\t').collect();
        let checkpoint_position = checkpoint_fields
            .get(1)
            .and_then(|position| position.parse::<u64>().ok())
            .unwrap_or_default();
        let checkpointed_rows = target.sql(
            "root",
            ROOT_PASSWORD,
            "SELECT COUNT(*) FROM cdc.ddl_replay_journal WHERE status='checkpointed' AND generated_sql IS NULL AND transformation_version='approved-source-only-create-group-v1';",
        );
        let later_rows = target.sql(
            "root",
            ROOT_PASSWORD,
            "SELECT COUNT(*) FROM zero_ddl_fixture.later_rows;",
        );
        if checkpoint_fields.first() == Some(&binlog_file)
            && checkpoint_position > xid_end
            && checkpointed_rows.trim() == "2"
            && later_rows.trim() == "1"
        {
            return stop_running_stream(child, Duration::from_millis(500), context);
        }
        if let Some(status) = child.try_wait().expect("poll stream-binlog") {
            let output = child
                .wait_with_output()
                .expect("collect exited stream-binlog output");
            panic!(
                "{context} exited before source-only checkpoint and later row; status {status}; checkpoint: {checkpoint}; journal rows: {}; later rows: {}; stdout: {}; stderr: {}",
                checkpointed_rows.trim(),
                later_rows.trim(),
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
    child.kill().expect("stop source-only stream after timeout");
    let output = child
        .wait_with_output()
        .expect("collect timed-out source-only stream");
    panic!(
        "{context} did not checkpoint the approved group and later row; stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn install_legacy_zero_position(target: &Container, start: u64) -> String {
    target.sql(
        "root",
        ROOT_PASSWORD,
        &format!(
            "INSERT INTO cdc.ddl_replay_journal (source_identity,source_server_id,binlog_file,event_start_position,event_end_position,schema_name,raw_sql,transformation_version,generated_sql,canonical_ast,pre_state,expected_post_state,status) SELECT source_identity,source_server_id,binlog_file,0,0,schema_name,raw_sql,transformation_version,generated_sql,canonical_ast,pre_state,expected_post_state,status FROM cdc.ddl_replay_journal WHERE event_start_position={start}; DELETE FROM cdc.ddl_replay_journal WHERE event_start_position={start};"
        ),
    );
    journal_rows(target)
}

fn assert_fixture_has_no_side_effects(target: &Container, checkpoint: &str) {
    assert_eq!(
        target.sql(
            "root",
            ROOT_PASSWORD,
            "SHOW TABLES FROM zero_ddl_fixture LIKE 'created_from_select';"
        ),
        ""
    );
    assert_eq!(
        target
            .sql(
                "root",
                ROOT_PASSWORD,
                "SELECT COUNT(*) FROM zero_ddl_fixture.later_rows;"
            )
            .trim(),
        "0"
    );
    let observed_checkpoint = target.sql(
        "root",
        ROOT_PASSWORD,
        &format!(
            "SELECT JSON_UNQUOTE(JSON_EXTRACT(checkpoint_json,'$.source_file')), JSON_EXTRACT(checkpoint_json,'$.source_position') FROM cdc.stream_checkpoint WHERE checkpoint_name='{CHECKPOINT_NAME}';"
        ),
    );
    assert_eq!(observed_checkpoint, checkpoint);
}

fn wait_for_tcp(port: u16) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while Instant::now() < deadline {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return;
        }
        thread::sleep(Duration::from_millis(50));
    }
    panic!("mapped local database port did not accept connections");
}

struct NativeDdlFixture {
    ca_file: PathBuf,
    source: Container,
    target: Container,
    source_port: u16,
    target_port: u16,
    binlog_file: String,
    initial_position: u64,
    _tls_dir: TempDir,
}

impl NativeDdlFixture {
    fn start(scenario: &str, legacy_event_pos: &str) -> Self {
        let temp = TempDir::new();
        let ca_file = generate_tls_material(&temp.0);
        let tls_mount = format!("--volume={}:/etc/cdc-tls:ro", temp.0.display());
        let mounts = [tls_mount];
        let suffix = format!("{scenario}-{}", std::process::id());
        let source = Container::start(
            SOURCE_IMAGE,
            &format!("zero-ddl-source-{suffix}"),
            &["--env=MYSQL_ROOT_PASSWORD=zero-ddl-native-root-only"],
            &mounts,
            &[
                "--server-id=881188",
                "--log-bin=source-bin",
                "--binlog-format=ROW",
                "--binlog-row-image=FULL",
                legacy_event_pos,
                "--gtid-domain-id=881188",
                "--ssl-ca=/etc/cdc-tls/ca.pem",
                "--ssl-cert=/etc/cdc-tls/server-cert.pem",
                "--ssl-key=/etc/cdc-tls/server-key.pem",
            ],
        );
        let target = Container::start(
            TARGET_IMAGE,
            &format!("zero-ddl-target-{suffix}"),
            &["--env=MYSQL_ROOT_PASSWORD=zero-ddl-native-root-only"],
            &mounts,
            &[
                "--ssl-ca=/etc/cdc-tls/ca.pem",
                "--ssl-cert=/etc/cdc-tls/server-cert.pem",
                "--ssl-key=/etc/cdc-tls/server-key.pem",
            ],
        );
        let source_port = source.port();
        let target_port = target.port();
        wait_for_tcp(source_port);
        wait_for_tcp(target_port);

        let (binlog_file, initial_position) = provision_native_ddl_databases(&source, &target);
        Self {
            _tls_dir: temp,
            ca_file,
            source,
            target,
            source_port,
            target_port,
            binlog_file,
            initial_position,
        }
    }
}

fn provision_native_ddl_databases(source: &Container, target: &Container) -> (String, u64) {
    source.sql(
        "root",
        ROOT_PASSWORD,
        "CREATE DATABASE zero_ddl_fixture; \
         CREATE TABLE zero_ddl_fixture.source_seed (id INT PRIMARY KEY, value_text VARCHAR(32)); \
         INSERT INTO zero_ddl_fixture.source_seed VALUES (1, 'copied'); \
         CREATE TABLE zero_ddl_fixture.later_rows (id INT PRIMARY KEY, value_text VARCHAR(32)); \
         CREATE USER 'cdc_reader'@'%' IDENTIFIED BY 'zero-ddl-native-source-only'; \
         GRANT REPLICATION SLAVE, REPLICATION CLIENT, SELECT ON *.* TO 'cdc_reader'@'%';",
    );
    target.sql(
        "root",
        ROOT_PASSWORD,
        "CREATE DATABASE zero_ddl_fixture; CREATE DATABASE cdc CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_ai_ci;",
    );
    let target_bootstrap = fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("fixtures/cdc-harness-target-bootstrap.sql"),
    )
    .expect("read native target bootstrap fixture");
    target.sql("root", ROOT_PASSWORD, &target_bootstrap);
    let recovery_bootstrap = fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("docs/stream-recovery-records-bootstrap.sql"),
    )
    .expect("read native recovery bootstrap fixture");
    target.sql("root", ROOT_PASSWORD, &recovery_bootstrap);
    target.sql(
        "root",
        ROOT_PASSWORD,
        "CREATE TABLE zero_ddl_fixture.source_seed (id INT PRIMARY KEY, value_text VARCHAR(32)); \
         CREATE TABLE zero_ddl_fixture.later_rows (id INT PRIMARY KEY, value_text VARCHAR(32)); \
         GRANT ALL PRIVILEGES ON zero_ddl_fixture.* TO 'cdc_stream'@'%';",
    );
    let initial = source.sql("root", ROOT_PASSWORD, "SHOW MASTER STATUS;");
    let initial_fields: Vec<&str> = initial.trim().split('\t').collect();
    assert!(initial_fields.len() >= 2, "SHOW MASTER STATUS: {initial}");
    let binlog_file = initial_fields[0].to_owned();
    let initial_position: u64 = initial_fields[1].parse().expect("initial position");
    let checkpoint = format!(
        "INSERT INTO cdc.stream_checkpoint(checkpoint_name, checkpoint_json) VALUES ('{CHECKPOINT_NAME}', '{{\"source_file\":\"{binlog_file}\",\"source_position\":{initial_position},\"gtid\":null,\"event_timestamp\":0,\"last_event\":{{\"event_type\":\"bootstrap\",\"description\":\"native fixture\"}}}}');"
    );
    target.sql("root", ROOT_PASSWORD, &checkpoint);

    (binlog_file, initial_position)
}

#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn stored_if_column_create_and_row_events_replay() {
    let fixture = NativeDdlFixture::start("stored-if-column", "--binlog-legacy-event-pos=ON");
    let source = &fixture.source;
    let target = &fixture.target;
    let ddl = include_str!("../fixtures/ddl/create-pass-it-on-posts.sql");
    source.sql(
        "root",
        ROOT_PASSWORD,
        &format!("USE zero_ddl_fixture;\n{};\n", ddl.trim_end()),
    );
    // The next GTID lets the stream distinguish standalone CREATE from grouped CTAS.
    source.sql("root", ROOT_PASSWORD, "INSERT INTO zero_ddl_fixture.pass_it_on_posts (theme_id,user_id,reason) VALUES (7,4000000001,'first');");
    let stream = run_stream(
        fixture.source_port,
        fixture.target_port,
        &fixture.ca_file,
        &fixture.binlog_file,
        fixture.initial_position,
        None,
    );
    let journal = "SELECT status, LOCATE('-- One live post per reader per week', raw_sql) > 0, \
                   LOCATE('pass_it_on_posts', raw_sql) > 0 FROM cdc.ddl_replay_journal;";
    let stream = wait_for_target_result(stream, target, journal, "checkpointed\t1\t1");

    let original_row = "SELECT is_active, live_user_id, reason, update_time FROM zero_ddl_fixture.pass_it_on_posts WHERE id=1;";
    let stream = wait_for_target_result(stream, target, original_row, "1\t4000000001\tfirst\tNULL");
    let alter = include_str!("../fixtures/ddl/alter-pass-it-on-posts.sql");
    source.sql(
        "root",
        ROOT_PASSWORD,
        &format!("USE zero_ddl_fixture;\n{};\n", alter.trim_end()),
    );
    let alter_journal = "SELECT status, RIGHT(generated_sql, 17), LOCATE('-- Defaults to pending', raw_sql) > 0 \
                         FROM cdc.ddl_replay_journal WHERE raw_sql LIKE '%ADD COLUMN IF NOT EXISTS `reason_status`%';";
    let stream = wait_for_target_result(
        stream,
        target,
        alter_journal,
        "checkpointed\tALGORITHM=INSTANT\t1",
    );
    assert_pass_it_on_posts_layout(source, target);
    let stream = replay_pass_it_on_posts_rows(stream, source, target);
    stop_running_stream(
        stream,
        Duration::ZERO,
        "after stored generated-column UPDATE",
    );
}

fn assert_pass_it_on_posts_layout(source: &Container, target: &Container) {
    let columns = "SELECT GROUP_CONCAT(column_name ORDER BY ordinal_position) \
                   FROM information_schema.columns WHERE table_schema='zero_ddl_fixture' AND table_name='pass_it_on_posts';";
    let expected = "id,theme_id,user_id,reason,reason_status,reason_flag,reason_retry_time,reason_check_attempts,is_active,is_hidden,moderation,live_user_id,create_time,update_time";
    for db in [source, target] {
        assert_eq!(db.sql("root", ROOT_PASSWORD, columns).trim(), expected);
    }
    let mysql_versions = "SELECT TOTAL_ROW_VERSIONS FROM information_schema.innodb_tables WHERE NAME='zero_ddl_fixture/pass_it_on_posts';";
    assert_eq!(
        target.sql("root", ROOT_PASSWORD, mysql_versions).trim(),
        "1"
    );
}

fn replay_pass_it_on_posts_rows(stream: Child, source: &Container, target: &Container) -> Child {
    let row_fields = "is_active, live_user_id, reason, reason_status, reason_flag, reason_retry_time, reason_check_attempts, moderation, update_time";
    let first_row =
        format!("SELECT {row_fields} FROM zero_ddl_fixture.pass_it_on_posts WHERE id=1;");
    let expected_defaults = "1\t4000000001\tfirst\t1\tNULL\tNULL\t0\t0\tNULL";
    for db in [source, target] {
        assert_eq!(
            db.sql("root", ROOT_PASSWORD, &first_row).trim(),
            expected_defaults
        );
    }
    source.sql(
        "root",
        ROOT_PASSWORD,
        "INSERT INTO zero_ddl_fixture.pass_it_on_posts \
         (theme_id,user_id,reason,reason_status,reason_flag,reason_retry_time,reason_check_attempts,moderation) \
         VALUES (7,4000000002,'checked',0,'spam','2026-01-01 00:00:01',3,2);",
    );
    let row = format!("SELECT {row_fields} FROM zero_ddl_fixture.pass_it_on_posts WHERE id=2;");
    let inserted = "1\t4000000002\tchecked\t0\tspam\t2026-01-01 00:00:01\t3\t2\tNULL";
    assert_eq!(source.sql("root", ROOT_PASSWORD, &row).trim(), inserted);
    let stream = wait_for_target_result(stream, target, &row, inserted);
    source.sql(
        "root",
        ROOT_PASSWORD,
        "UPDATE zero_ddl_fixture.pass_it_on_posts SET is_active=0, reason='removed', reason_status=1, \
         reason_flag='other', reason_retry_time='2026-01-01 00:00:02', reason_check_attempts=4, moderation=1, \
         update_time='2026-01-01 01:02:03' WHERE id=2;",
    );
    let updated = "0\tNULL\tremoved\t1\tother\t2026-01-01 00:00:02\t4\t1\t2026-01-01 01:02:03";
    assert_eq!(source.sql("root", ROOT_PASSWORD, &row).trim(), updated);
    wait_for_target_result(stream, target, &row, updated)
}

fn wait_for_target_result(
    mut child: Child,
    target: &Container,
    query: &str,
    expected: &str,
) -> Child {
    let deadline = Instant::now() + Duration::from_secs(25);
    loop {
        let actual = target.sql("root", ROOT_PASSWORD, query);
        if actual.trim() == expected {
            return child;
        }
        if child.try_wait().expect("poll CDC process").is_some() || Instant::now() >= deadline {
            let _ = child.kill();
            let output = child
                .wait_with_output()
                .expect("collect CDC process output");
            panic!(
                "expected {expected:?} for {query}, got {actual:?}; stdout: {}; stderr: {}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
        }
        thread::sleep(Duration::from_millis(100));
    }
}

#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn source_only_ctas_drop_replays_fresh_and_from_pending() {
    let fixture = NativeDdlFixture::start("ctas-drop", "--binlog-legacy-event-pos=ON");
    let source = &fixture.source;
    let target = &fixture.target;
    source.sql(
        "root",
        ROOT_PASSWORD,
        "USE zero_ddl_fixture; \
         CREATE TABLE backup_fresh AS SELECT id FROM source_seed; \
         CREATE TABLE backup_pending AS SELECT id FROM source_seed; \
         DROP TABLE backup_fresh; \
         INSERT INTO later_rows VALUES (101, 'after fresh drop');",
    );
    wait_for_later_row(&fixture, 101);
    assert_checkpointed_source_only_drop(target, "backup_fresh");

    source.sql("root", ROOT_PASSWORD, "FLUSH BINARY LOGS;");
    let master = source.sql("root", ROOT_PASSWORD, "SHOW MASTER STATUS;");
    let (next_file, _) = master.split_once('\t').expect("rotated binlog file");
    source.sql(
        "root",
        ROOT_PASSWORD,
        "USE zero_ddl_fixture; DROP TABLE backup_pending; \
         INSERT INTO later_rows VALUES (102, 'after pending drop');",
    );
    insert_native_pending_drop(&fixture, next_file);
    assert_eq!(
        native_drop_status(target, "backup_pending"),
        "translation_pending\t1\t1"
    );
    wait_for_later_row(&fixture, 102);
    assert_checkpointed_source_only_drop(target, "backup_pending");
    assert_eq!(
        target
            .sql(
                "root",
                ROOT_PASSWORD,
                "SELECT id,value_text FROM zero_ddl_fixture.later_rows ORDER BY id;"
            )
            .trim(),
        "101\tafter fresh drop\n102\tafter pending drop",
    );
}

fn insert_native_pending_drop(fixture: &NativeDdlFixture, file: &str) {
    let events = fixture.source.sql(
        "root",
        ROOT_PASSWORD,
        &format!("SHOW BINLOG EVENTS IN '{file}';"),
    );
    let row = events
        .lines()
        .map(|row| row.split('\t').collect::<Vec<_>>())
        .find(|row| {
            row.get(2) == Some(&"Query")
                && row.get(5).is_some_and(|sql| {
                    sql.contains("DROP TABLE `backup_pending` /* generated by server */")
                })
        })
        .unwrap_or_else(|| panic!("missing generated DROP in native binlog: {events}"));
    let raw = row[5]
        .split_once("; ")
        .expect("schema prefix before DROP")
        .1;
    let server_id = row[3];
    let (start, end) = (row[1], row[4]);
    fixture.target.sql(
        "root", ROOT_PASSWORD,
        &format!("INSERT INTO cdc.ddl_replay_journal (source_identity,source_server_id,binlog_file,event_start_position,event_end_position,schema_name,raw_sql,transformation_version,canonical_ast,pre_state,expected_post_state,status) VALUES ('{SOURCE_IDENTITY}#server-id={server_id}',{server_id},'{file}',{start},{end},'zero_ddl_fixture','{raw}','translator-unavailable','','','','translation_pending');"),
    );
}

#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn drop_and_readd_resets_existing_values_with_equal_schema() {
    let fixture = NativeDdlFixture::start("drop-readd", "--binlog-legacy-event-pos=ON");
    let source = &fixture.source;
    let target = &fixture.target;
    let row = "SELECT id, value_text FROM zero_ddl_fixture.source_seed WHERE id=1;";
    target.sql(
        "root",
        ROOT_PASSWORD,
        "INSERT INTO zero_ddl_fixture.source_seed VALUES (1, 'copied');",
    );
    for database in [source, target] {
        assert_eq!(database.sql("root", ROOT_PASSWORD, row).trim(), "1\tcopied");
    }

    source.sql(
        "root",
        ROOT_PASSWORD,
        "USE zero_ddl_fixture; \
         ALTER TABLE source_seed ADD COLUMN value_text VARCHAR(32) NULL, DROP COLUMN IF EXISTS VALUE_TEXT; \
         INSERT INTO later_rows VALUES (103, 'after column reset');",
    );
    wait_for_later_row(&fixture, 103);
    for database in [source, target] {
        assert_eq!(database.sql("root", ROOT_PASSWORD, row).trim(), "1\tNULL");
    }
    let journal = target.sql(
        "root",
        ROOT_PASSWORD,
        "SELECT status, BINARY pre_state = BINARY expected_post_state, generated_sql \
         FROM cdc.ddl_replay_journal WHERE raw_sql LIKE 'ALTER TABLE source_seed %';",
    );
    assert_eq!(
        journal.trim(),
        concat!(
            "checkpointed\t1\tALTER TABLE `source_seed` DROP COLUMN `value_text`, ",
            "ADD COLUMN `value_text` VARCHAR(32) NULL DEFAULT NULL",
        )
    );
}

#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn drop_and_readd_with_present_guarded_add_leaves_column_absent() {
    let fixture = NativeDdlFixture::start("guarded-readd", "--binlog-legacy-event-pos=ON");
    let source = &fixture.source;
    let target = &fixture.target;
    let columns = "SELECT COLUMN_NAME FROM information_schema.columns \
                   WHERE TABLE_SCHEMA='zero_ddl_fixture' AND TABLE_NAME='source_seed' \
                   ORDER BY ORDINAL_POSITION;";
    for database in [source, target] {
        assert_eq!(
            database.sql("root", ROOT_PASSWORD, columns).trim(),
            "id\nvalue_text"
        );
    }
    let warnings = source.sql(
        "root",
        ROOT_PASSWORD,
        "USE zero_ddl_fixture; \
         ALTER TABLE source_seed DROP COLUMN IF EXISTS VALUE_TEXT, ADD COLUMN IF NOT EXISTS value_text VARCHAR(32) NULL; \
         SHOW WARNINGS; INSERT INTO later_rows VALUES (104, 'after guarded removal');",
    );
    assert_eq!(
        warnings.trim(),
        "Note\t1060\tDuplicate column name 'value_text'"
    );
    wait_for_later_row(&fixture, 104);
    for database in [source, target] {
        assert_eq!(database.sql("root", ROOT_PASSWORD, columns).trim(), "id");
    }
    let journal = target.sql(
        "root",
        ROOT_PASSWORD,
        "SELECT status, BINARY pre_state = BINARY expected_post_state, generated_sql \
         FROM cdc.ddl_replay_journal WHERE raw_sql LIKE '%ADD COLUMN IF NOT EXISTS value_text%';",
    );
    assert_eq!(
        journal.trim(),
        "checkpointed\t0\tALTER TABLE `source_seed` DROP COLUMN `value_text`"
    );
}

#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn reset_replays_shared_pre_statement_guards() {
    let fixture = NativeDdlFixture::start("reset-guards", "--binlog-legacy-event-pos=ON");
    fixture.source.sql(
        "root",
        ROOT_PASSWORD,
        "USE zero_ddl_fixture;
         ALTER TABLE source_seed DROP COLUMN IF EXISTS value_text, DROP COLUMN IF EXISTS VALUE_TEXT,
            ADD COLUMN value_text VARCHAR(32) NULL;
         ALTER TABLE source_seed ADD COLUMN IF NOT EXISTS c VARCHAR(16) NULL, DROP COLUMN IF EXISTS C;
         ALTER TABLE source_seed DROP COLUMN IF EXISTS d, ADD COLUMN IF NOT EXISTS d VARCHAR(16) NULL,
            ADD COLUMN IF NOT EXISTS D VARCHAR(32) NULL;
         INSERT INTO later_rows VALUES (104, 'after guarded alterations');",
    );
    wait_for_later_row(&fixture, 104);
    for db in [&fixture.source, &fixture.target] {
        let state = db.sql(
            "root",
            ROOT_PASSWORD,
            "SELECT COLUMN_NAME, COLUMN_TYPE FROM information_schema.columns
             WHERE TABLE_SCHEMA='zero_ddl_fixture' AND TABLE_NAME='source_seed' AND COLUMN_NAME <> 'id'
             ORDER BY ORDINAL_POSITION;",
        );
        assert_eq!(
            state.trim(),
            "value_text\tvarchar(32)\nc\tvarchar(16)\nd\tvarchar(16)"
        );
    }
    let journal = fixture.target.sql(
        "root",
        ROOT_PASSWORD,
        "SELECT status, generated_sql FROM cdc.ddl_replay_journal
         WHERE raw_sql LIKE 'ALTER TABLE source_seed %' ORDER BY event_start_position;",
    );
    assert_eq!(
        journal.trim(),
        concat!(
            "checkpointed\tALTER TABLE `source_seed` DROP COLUMN `value_text`, ADD COLUMN `value_text` VARCHAR(32) NULL DEFAULT NULL\n",
            "checkpointed\tALTER TABLE `source_seed` ADD COLUMN `c` VARCHAR(16) NULL DEFAULT NULL\n",
            "checkpointed\tALTER TABLE `source_seed` ADD COLUMN `d` VARCHAR(16) NULL DEFAULT NULL",
        )
    );
}

#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn reset_verifies_without_the_skipped_guarded_json_alias() {
    let fixture = NativeDdlFixture::start("reset-skip-json", "--binlog-legacy-event-pos=ON");
    for db in [&fixture.source, &fixture.target] {
        db.sql(
            "root", ROOT_PASSWORD,
            "SET SESSION sql_log_bin=0; CREATE TABLE zero_ddl_fixture.t (id INT PRIMARY KEY, d INT, c INT) ENGINE=InnoDB;",
        );
    }
    fixture.source.sql(
        "root", ROOT_PASSWORD,
        "USE zero_ddl_fixture;
         ALTER TABLE t ADD COLUMN c VARCHAR(16) NULL, ADD COLUMN IF NOT EXISTS c JSON DEFAULT NULL, DROP COLUMN IF EXISTS c;
         INSERT INTO later_rows VALUES (105, 'after skipping the guarded JSON add');",
    );
    wait_for_later_row(&fixture, 105);
    for db in [&fixture.source, &fixture.target] {
        let state = db.sql(
            "root", ROOT_PASSWORD,
            "SELECT COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH FROM information_schema.columns
             WHERE TABLE_SCHEMA='zero_ddl_fixture' AND TABLE_NAME='t' ORDER BY ORDINAL_POSITION;
             SELECT COUNT(*) FROM information_schema.TABLE_CONSTRAINTS
             WHERE TABLE_SCHEMA='zero_ddl_fixture' AND TABLE_NAME='t' AND CONSTRAINT_TYPE='CHECK';",
        );
        assert_eq!(
            state.trim(),
            "id\tint\tNULL\nd\tint\tNULL\nc\tvarchar\t16\n0"
        );
    }
    let journal = fixture.target.sql(
        "root", ROOT_PASSWORD,
        "SELECT status, generated_sql FROM cdc.ddl_replay_journal WHERE raw_sql LIKE 'ALTER TABLE t %';",
    );
    assert_eq!(
        journal.trim(),
        "checkpointed\tALTER TABLE `t` DROP COLUMN `c`, ADD COLUMN `c` VARCHAR(16) NULL DEFAULT NULL"
    );
}

#[cfg(feature = "integration-failpoints")]
#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn equal_schema_reset_crash_before_target_execution_stays_blocked() {
    assert_equal_schema_reset_crash("prepare-failure", "after-journal-prepare", "copied");
}

#[cfg(feature = "integration-failpoints")]
#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn equal_schema_reset_crash_after_target_execution_stays_blocked() {
    assert_equal_schema_reset_crash(
        "post-ddl-pre-applied",
        "after-ddl-before-journal-applied",
        "NULL",
    );
}

#[cfg(feature = "integration-failpoints")]
fn assert_equal_schema_reset_crash(failpoint: &str, boundary: &str, target_value: &str) {
    let fixture = NativeDdlFixture::start(failpoint, "--binlog-legacy-event-pos=ON");
    let target = &fixture.target;
    target.sql(
        "root",
        ROOT_PASSWORD,
        "INSERT INTO zero_ddl_fixture.source_seed VALUES (1, 'copied');",
    );
    let checkpoint_query = format!(
        "SELECT checkpoint_json FROM cdc.stream_checkpoint WHERE checkpoint_name='{CHECKPOINT_NAME}';"
    );
    let checkpoint = target.sql("root", ROOT_PASSWORD, &checkpoint_query);
    assert!(!checkpoint.trim().is_empty());
    fixture.source.sql(
        "root",
        ROOT_PASSWORD,
        "USE zero_ddl_fixture;
         ALTER TABLE source_seed DROP COLUMN IF EXISTS VALUE_TEXT, ADD COLUMN value_text VARCHAR(32) NULL;
         INSERT INTO later_rows VALUES (105, 'must not replay');",
    );
    let mut command = stream_command(
        fixture.source_port,
        fixture.target_port,
        &fixture.ca_file,
        &fixture.binlog_file,
        fixture.initial_position,
    );
    let crashed = wait_for_process_exit(
        command
            .args(["--integration-failpoint", failpoint])
            .spawn()
            .unwrap(),
        Duration::from_secs(25),
        boundary,
    );
    let stderr = String::from_utf8_lossy(&crashed.stderr);
    assert_eq!(crashed.status.code(), Some(70), "{stderr}");
    assert!(
        stderr.contains(&format!("cdc_integration_failpoint boundary={boundary}")),
        "{stderr}"
    );
    assert_reset_crash_state(target, "prepared", target_value);
    let alter_count_query = "SHOW GLOBAL STATUS LIKE 'Com_alter_table';";
    let alter_count = target.sql("root", ROOT_PASSWORD, alter_count_query);
    assert!(!alter_count.trim().is_empty());
    for _ in 0..2 {
        let restarted = run_stream(
            fixture.source_port,
            fixture.target_port,
            &fixture.ca_file,
            &fixture.binlog_file,
            fixture.initial_position,
            None,
        );
        let output =
            wait_for_process_exit(restarted, Duration::from_secs(25), "blocked reset restart");
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(
            !output.status.success() && stderr.contains("blocked"),
            "{stderr}"
        );
        assert_reset_crash_state(target, "blocked", target_value);
        assert_eq!(
            target.sql("root", ROOT_PASSWORD, alter_count_query),
            alter_count
        );
        assert_eq!(
            target.sql("root", ROOT_PASSWORD, &checkpoint_query),
            checkpoint
        );
    }
}

#[cfg(feature = "integration-failpoints")]
fn assert_reset_crash_state(target: &Container, status: &str, value: &str) {
    let actual = target.sql(
        "root",
        ROOT_PASSWORD,
        "SELECT status, BINARY pre_state = BINARY expected_post_state, generated_sql
         FROM cdc.ddl_replay_journal WHERE raw_sql LIKE 'ALTER TABLE source_seed %';
         SELECT value_text FROM zero_ddl_fixture.source_seed WHERE id=1;
         SELECT COUNT(*) FROM zero_ddl_fixture.later_rows;",
    );
    assert_eq!(
        actual.trim(),
        format!(
            "{status}\t1\tALTER TABLE `source_seed` DROP COLUMN `value_text`, ADD COLUMN `value_text` VARCHAR(32) NULL DEFAULT NULL\n{value}\n0"
        )
    );
}

fn wait_for_later_row(fixture: &NativeDdlFixture, id: u64) {
    let mut child = run_stream(
        fixture.source_port,
        fixture.target_port,
        &fixture.ca_file,
        &fixture.binlog_file,
        fixture.initial_position,
        None,
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    let query = format!("SELECT id FROM zero_ddl_fixture.later_rows WHERE id={id};");
    while Instant::now() < deadline {
        if !fixture
            .target
            .sql("root", ROOT_PASSWORD, &query)
            .trim()
            .is_empty()
        {
            stop_running_stream(child, Duration::from_millis(100), "after later row replay");
            return;
        }
        if child.try_wait().expect("poll CDC process").is_some() {
            break;
        }
        thread::sleep(Duration::from_millis(100));
    }
    let output = stop_running_stream(child, Duration::ZERO, "later row did not replay");
    panic!(
        "missing later row {id}; stdout: {}; stderr: {}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

fn native_drop_status(target: &Container, table: &str) -> String {
    target.sql("root", ROOT_PASSWORD, &format!("SELECT status,generated_sql IS NULL,BINARY pre_state = BINARY expected_post_state FROM cdc.ddl_replay_journal WHERE raw_sql='DROP TABLE `{table}` /* generated by server */';")).trim().to_owned()
}

fn assert_checkpointed_source_only_drop(target: &Container, table: &str) {
    assert_eq!(native_drop_status(target, table), "checkpointed\t1\t1");
    let proof = target.sql("root", ROOT_PASSWORD, &format!(
        "SELECT COUNT(*) FROM cdc.ddl_replay_journal AS drop_event \
         JOIN cdc.ddl_replay_journal AS create_event ON create_event.source_identity=JSON_UNQUOTE(JSON_EXTRACT(drop_event.canonical_ast,'$.source_only_create.source_identity')) \
           AND create_event.binlog_file=JSON_UNQUOTE(JSON_EXTRACT(drop_event.canonical_ast,'$.source_only_create.binlog_file')) \
           AND create_event.event_start_position=JSON_EXTRACT(drop_event.canonical_ast,'$.source_only_create.event_start_position') \
         WHERE drop_event.raw_sql='DROP TABLE `{table}` /* generated by server */' \
           AND drop_event.transformation_version='source-only-ctas-drop-v1' \
           AND create_event.status='checkpointed' AND create_event.generated_sql IS NULL \
           AND create_event.transformation_version='replicated-ctas-source-only-v1' \
           AND JSON_UNQUOTE(JSON_EXTRACT(create_event.canonical_ast,'$.primary_object'))='{table}'; \
         SELECT COUNT(*) FROM information_schema.tables WHERE table_schema='zero_ddl_fixture' AND table_name='{table}';"
    ));
    assert_eq!(
        proof.trim(),
        "1\n0",
        "source-only CREATE proof and target absence"
    );
}

#[test]
#[ignore = "starts locally available MariaDB 11.8.8 and MySQL 8.4.11 containers; images are never pulled"]
fn zero_end_create_as_select_persists_exact_barrier_and_survives_restart() {
    let NativeDdlFixture {
        _tls_dir,
        ca_file,
        source,
        target,
        source_port,
        target_port,
        binlog_file,
        initial_position,
    } = NativeDdlFixture::start("zero", "--binlog-legacy-event-pos=OFF");
    let binlog_file = binlog_file.as_str();

    source.sql(
        "root",
        ROOT_PASSWORD,
        "USE zero_ddl_fixture; \
         CREATE TABLE IF NOT EXISTS created_from_select AS SELECT id, value_text FROM source_seed; \
         INSERT INTO later_rows VALUES (99, 'must remain unapplied');",
    );

    let events = source.sql(
        "root",
        ROOT_PASSWORD,
        &format!("SHOW BINLOG EVENTS IN '{binlog_file}' FROM {initial_position};"),
    );
    let event_rows: Vec<Vec<&str>> = events
        .lines()
        .map(|line| line.split('\t').collect())
        .collect();
    let create_index = event_rows
        .iter()
        .position(|row| {
            row.len() > 5 && row[2] == "Query" && row[5].contains("CREATE TABLE IF NOT EXISTS")
        })
        .expect("physical Query event for CREATE TABLE IF NOT EXISTS");
    let create_row = &event_rows[create_index];
    let create_start: u64 = create_row[1].parse().expect("CREATE event start position");
    let next_event_start: u64 = event_rows
        .get(create_index + 1)
        .expect("event after CREATE Query")
        .get(1)
        .expect("next event start")
        .parse()
        .expect("next event start position");
    let xid = event_rows
        .iter()
        .skip(create_index + 1)
        .find(|row| row.len() > 4 && row[2] == "Xid")
        .expect("transaction XID after CREATE Query");
    let xid_start: u64 = xid[1].parse().expect("XID start position");
    let xid_end: u64 = xid[4].parse().expect("XID end position");
    let table_map = event_rows
        .iter()
        .skip(create_index + 1)
        .find(|row| row.len() > 2 && row[2] == "Table_map")
        .expect("table map event after CREATE Query");
    assert!(
        table_map
            .get(5)
            .is_some_and(|info| info.contains("zero_ddl_fixture.created_from_select")),
        "table map does not identify the expected backup table: {table_map:?}"
    );
    let table_map_start: u64 = table_map[1].parse().expect("table map start position");
    let annotation_bytes = table_map_start
        .checked_sub(next_event_start)
        .expect("table map follows the annotated DDL event");
    let write_events = event_rows
        .iter()
        .skip(create_index + 1)
        .take_while(|row| row.len() > 2 && row[2] != "Xid")
        .filter(|row| row.len() > 2 && row[2].starts_with("Write_rows"))
        .count();
    assert!(
        write_events > 0,
        "SHOW BINLOG EVENTS has no Write_rows event: {events}"
    );
    assert!(
        annotation_bytes > 0,
        "SHOW BINLOG EVENTS has no annotation gap: {events}"
    );
    assert!(
        xid_end > xid_start,
        "XID end must follow the transaction start"
    );

    let journal_query = "SELECT source_identity,binlog_file,event_start_position,event_end_position,status,raw_sql FROM cdc.ddl_replay_journal;";
    let first = run_stream(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        None,
    );
    let (journal, first_output) =
        wait_for_pending_and_stop(first, &target, journal_query, "first stream-binlog run");
    let first_log = format!(
        "{}{}",
        String::from_utf8_lossy(&first_output.stdout),
        String::from_utf8_lossy(&first_output.stderr)
    );
    assert!(
        first_log.contains("DDL_blocked"),
        "stream did not report its barrier: {first_log}"
    );
    let fields: Vec<&str> = journal.trim().split('\t').collect();
    assert_eq!(
        fields.len(),
        6,
        "expected one complete journal row: {journal}"
    );
    assert_eq!(fields[0], format!("{SOURCE_IDENTITY}#server-id=881188"));
    assert_eq!(fields[1], binlog_file);
    assert_eq!(
        fields[2].parse::<u64>().expect("journal start"),
        create_start
    );
    assert_eq!(
        fields[3].parse::<u64>().expect("journal end"),
        next_event_start
    );
    assert_eq!(fields[4], "translation_pending");
    assert!(
        !fields[2..4].contains(&"0"),
        "journal has zero coordinate: {journal}"
    );
    assert!(fields[5].contains("CREATE TABLE IF NOT EXISTS"));

    assert_eq!(
        target.sql(
            "root",
            ROOT_PASSWORD,
            "SHOW TABLES FROM zero_ddl_fixture LIKE 'created_from_select';"
        ),
        ""
    );
    assert_eq!(
        target
            .sql(
                "root",
                ROOT_PASSWORD,
                "SELECT COUNT(*) FROM zero_ddl_fixture.later_rows;"
            )
            .trim(),
        "0"
    );
    let checkpoint_query = format!(
        "SELECT JSON_UNQUOTE(JSON_EXTRACT(checkpoint_json,'$.source_file')), JSON_EXTRACT(checkpoint_json,'$.source_position') FROM cdc.stream_checkpoint WHERE checkpoint_name='{CHECKPOINT_NAME}';"
    );
    let checkpoint_state = target.sql("root", ROOT_PASSWORD, &checkpoint_query);
    let checkpoint_fields: Vec<&str> = checkpoint_state.trim().split('\t').collect();
    assert_eq!(checkpoint_fields[0], binlog_file);
    assert_eq!(
        checkpoint_fields[1]
            .parse::<u64>()
            .expect("checkpoint position"),
        initial_position
    );
    assert!(
        checkpoint_fields[1]
            .parse::<u64>()
            .expect("checkpoint position")
            < xid_start,
        "checkpoint passed the blocked transaction XID: {checkpoint_state}"
    );

    let restarted = run_stream(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        None,
    );
    let restart_output = stop_running_stream(
        restarted,
        Duration::from_secs(3),
        "restarted stream-binlog run",
    );
    let restart_log = format!(
        "{}{}",
        String::from_utf8_lossy(&restart_output.stdout),
        String::from_utf8_lossy(&restart_output.stderr)
    );
    assert!(
        restart_log.contains("DDL_blocked"),
        "restart did not reach the same barrier: {restart_log}"
    );
    assert_eq!(target.sql("root", ROOT_PASSWORD, journal_query), journal);
    assert_eq!(
        target.sql("root", ROOT_PASSWORD, &checkpoint_query),
        checkpoint_state
    );
    assert_eq!(
        target.sql(
            "root",
            ROOT_PASSWORD,
            "SHOW TABLES FROM zero_ddl_fixture LIKE 'created_from_select';"
        ),
        ""
    );
    assert_eq!(
        target
            .sql(
                "root",
                ROOT_PASSWORD,
                "SELECT COUNT(*) FROM zero_ddl_fixture.later_rows;"
            )
            .trim(),
        "0"
    );

    let corrected_journal = journal_rows(&target);
    let legacy_journal = install_legacy_zero_position(&target, create_start);
    let legacy_fields: Vec<&str> = legacy_journal.trim().split('\t').collect();
    assert_eq!(legacy_fields[3..5], ["0", "0"]);
    assert_eq!(legacy_fields[12], "translation_pending");
    assert_eq!(legacy_fields[6], fields[5]);
    assert_fixture_has_no_side_effects(&target, &checkpoint_state);

    let unapproved = run_stream(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        None,
    );
    let unapproved_output = wait_for_process_exit(
        unapproved,
        Duration::from_secs(8),
        "stream without position approval",
    );
    assert!(!unapproved_output.status.success());
    assert_eq!(journal_rows(&target), legacy_journal);
    assert_fixture_has_no_side_effects(&target, &checkpoint_state);
    assert!(
        String::from_utf8_lossy(&unapproved_output.stderr).contains("automatic DDL barrier"),
        "unapproved legacy barrier was not held: {}",
        String::from_utf8_lossy(&unapproved_output.stderr)
    );

    let invalid_approval = "wrong-position-approval";
    let rejected = run_stream(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        Some(invalid_approval),
    );
    let rejected_output = wait_for_process_exit(
        rejected,
        Duration::from_secs(8),
        "stream with incorrect position approval",
    );
    assert!(!rejected_output.status.success());
    assert!(
        String::from_utf8_lossy(&rejected_output.stderr)
            .contains("automatic DDL position repair rejected"),
        "incorrect approval did not fail with a safe reason: {}",
        String::from_utf8_lossy(&rejected_output.stderr)
    );
    assert_eq!(journal_rows(&target), legacy_journal);
    assert_fixture_has_no_side_effects(&target, &checkpoint_state);

    let corrected_fields: Vec<&str> = corrected_journal.trim().split('\t').collect();
    let scoped_identity = corrected_fields[0];
    assert_eq!(
        scoped_identity,
        format!("{SOURCE_IDENTITY}#server-id={}", corrected_fields[1])
    );
    let statement_hash = target.sql(
        "root",
        ROOT_PASSWORD,
        "SELECT SHA2(raw_sql,256) FROM cdc.ddl_replay_journal WHERE event_start_position=0 AND event_end_position=0;",
    );
    let statement_hash = statement_hash.trim();
    assert_eq!(
        statement_hash.len(),
        64,
        "unexpected raw SQL hash: {statement_hash:?}"
    );
    let approval = approval_for_position(
        scoped_identity,
        binlog_file,
        initial_position,
        create_start,
        next_event_start,
        statement_hash.trim(),
    );
    let approved = run_stream(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        Some(&approval),
    );
    let approved_output = wait_for_process_exit(
        approved,
        Duration::from_secs(8),
        "stream with exact position approval",
    );
    assert!(!approved_output.status.success());
    assert!(
        String::from_utf8_lossy(&approved_output.stderr)
            .contains("automatic DDL position verified"),
        "approved repair did not report the corrected barrier: {}",
        String::from_utf8_lossy(&approved_output.stderr)
    );
    let repaired_journal = journal_rows(&target);
    let repaired_rows: Vec<&str> = repaired_journal.lines().collect();
    assert_eq!(
        repaired_rows.len(),
        2,
        "expected preserved legacy and corrected rows: {repaired_journal}"
    );
    assert!(repaired_rows.contains(&corrected_journal.trim()));
    let repaired_legacy: Vec<&str> = repaired_rows[0].split('\t').collect();
    assert_eq!(repaired_legacy[3..5], ["0", "0"]);
    assert_eq!(repaired_legacy[12], "translation_pending");
    assert_fixture_has_no_side_effects(&target, &checkpoint_state);

    let repeated = run_stream(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        Some(&approval),
    );
    let repeated_output = wait_for_process_exit(
        repeated,
        Duration::from_secs(8),
        "repeat stream with exact position approval",
    );
    assert!(!repeated_output.status.success());
    assert!(
        String::from_utf8_lossy(&repeated_output.stderr)
            .contains("automatic DDL position verified"),
        "repeated approval did not reach the same corrected barrier: {}",
        String::from_utf8_lossy(&repeated_output.stderr)
    );
    assert_eq!(journal_rows(&target), repaired_journal);
    assert_fixture_has_no_side_effects(&target, &checkpoint_state);

    let no_group_approval = run_stream(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        Some(&approval),
    );
    let no_group_output = wait_for_process_exit(
        no_group_approval,
        Duration::from_secs(8),
        "stream without source-only group approval",
    );
    assert!(!no_group_output.status.success());
    assert_eq!(journal_rows(&target), repaired_journal);
    assert_fixture_has_no_side_effects(&target, &checkpoint_state);

    for (label, invalid_group_approval) in [
        (
            "wrong table",
            source_only_approval(
                &approval,
                "wrong_backup_table",
                write_events,
                annotation_bytes,
                xid_end,
            ),
        ),
        (
            "wrong write count",
            source_only_approval(
                &approval,
                "created_from_select",
                write_events + 1,
                annotation_bytes,
                xid_end,
            ),
        ),
        (
            "wrong annotation length",
            source_only_approval(
                &approval,
                "created_from_select",
                write_events,
                annotation_bytes + 1,
                xid_end,
            ),
        ),
        (
            "wrong XID end",
            source_only_approval(
                &approval,
                "created_from_select",
                write_events,
                annotation_bytes,
                xid_end + 1,
            ),
        ),
    ] {
        let rejected = run_stream_with_source_only_approval(
            source_port,
            target_port,
            &ca_file,
            binlog_file,
            initial_position,
            Some(&approval),
            Some(&invalid_group_approval),
        );
        let rejected_output = wait_for_process_exit(
            rejected,
            Duration::from_secs(8),
            &format!("stream with {label} source-only approval"),
        );
        let rejected_log = format!(
            "{}{}",
            String::from_utf8_lossy(&rejected_output.stdout),
            String::from_utf8_lossy(&rejected_output.stderr)
        );
        assert!(
            !rejected_output.status.success(),
            "{label} source-only approval unexpectedly succeeded: {rejected_log}"
        );
        assert!(
            rejected_log.contains("approved source-only CREATE group rejected")
                || rejected_log.contains("approved source-only group rejected"),
            "{label} source-only approval failed for an unexpected reason: {rejected_log}"
        );
        assert_eq!(journal_rows(&target), repaired_journal);
        assert_fixture_has_no_side_effects(&target, &checkpoint_state);
    }

    let group_approval = source_only_approval(
        &approval,
        "created_from_select",
        write_events,
        annotation_bytes,
        xid_end,
    );
    target.sql(
        "root",
        ROOT_PASSWORD,
        "CREATE TRIGGER cdc.reject_source_only_checkpoint BEFORE UPDATE ON cdc.stream_checkpoint FOR EACH ROW SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT='native fixture rejects checkpoint update';",
    );
    let rollback_probe = run_stream_with_source_only_approval(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        Some(&approval),
        Some(&group_approval),
    );
    let rollback_output = wait_for_process_exit(
        rollback_probe,
        Duration::from_secs(8),
        "stream with checkpoint-rejecting trigger",
    );
    assert!(!rollback_output.status.success());
    assert_eq!(journal_rows(&target), repaired_journal);
    assert_fixture_has_no_side_effects(&target, &checkpoint_state);
    target.sql(
        "root",
        ROOT_PASSWORD,
        "DROP TRIGGER cdc.reject_source_only_checkpoint;",
    );

    let approved = run_stream_with_source_only_approval(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        Some(&approval),
        Some(&group_approval),
    );
    let approved_output = wait_for_source_only_group_and_stop(
        approved,
        &target,
        binlog_file,
        xid_end,
        "stream with exact source-only group approval",
    );
    let approved_log = format!(
        "{}{}",
        String::from_utf8_lossy(&approved_output.stdout),
        String::from_utf8_lossy(&approved_output.stderr)
    );
    assert!(
        approved_log.contains("cdc_source_only_create_group_checkpointed"),
        "approved group did not report checkpoint completion: {approved_log}"
    );
    let checkpoint_after_group = target.sql("root", ROOT_PASSWORD, &checkpoint_query);
    let checkpoint_after_group_fields: Vec<&str> =
        checkpoint_after_group.trim().split('\t').collect();
    assert_eq!(checkpoint_after_group_fields[0], binlog_file);
    assert!(
        checkpoint_after_group_fields[1]
            .parse::<u64>()
            .expect("approved checkpoint position")
            > xid_end,
        "checkpoint did not advance beyond the approved XID: {checkpoint_after_group}"
    );
    assert_eq!(
        target.sql(
            "root",
            ROOT_PASSWORD,
            "SHOW TABLES FROM zero_ddl_fixture LIKE 'created_from_select';"
        ),
        ""
    );
    let source_only_journal = journal_rows(&target);
    let source_only_rows: Vec<Vec<&str>> = source_only_journal
        .lines()
        .map(|row| row.split('\t').collect())
        .collect();
    assert_eq!(source_only_rows.len(), 2);
    for row in source_only_rows {
        assert_eq!(row[7], "approved-source-only-create-group-v1");
        assert_eq!(row[8], "<null>");
        assert!(row[9].contains("source_only_create_group"));
        assert_eq!(row[12], "checkpointed");
    }
    assert_eq!(
        target
            .sql(
                "root",
                ROOT_PASSWORD,
                "SELECT COUNT(*) FROM zero_ddl_fixture.later_rows;"
            )
            .trim(),
        "1"
    );

    let resumed = run_stream_with_source_only_approval(
        source_port,
        target_port,
        &ca_file,
        binlog_file,
        initial_position,
        Some(&approval),
        Some(&group_approval),
    );
    let resumed_output = stop_running_stream(
        resumed,
        Duration::from_secs(2),
        "restart with consumed source-only approval",
    );
    assert_eq!(journal_rows(&target), source_only_journal);
    assert_eq!(
        target.sql("root", ROOT_PASSWORD, &checkpoint_query),
        checkpoint_after_group
    );
    assert_eq!(
        target
            .sql(
                "root",
                ROOT_PASSWORD,
                "SELECT COUNT(*) FROM zero_ddl_fixture.later_rows;"
            )
            .trim(),
        "1"
    );
    assert!(
        !String::from_utf8_lossy(&resumed_output.stderr)
            .contains("cdc_source_only_create_group_checkpointed"),
        "consumed approval replayed the source-only group: {}",
        String::from_utf8_lossy(&resumed_output.stderr)
    );
}
