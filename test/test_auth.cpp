#include <qtnats/qtnats.h>

#include <atomic>

#include <QCoreApplication>
#include <QElapsedTimer>
#include <QFile>
#include <QProcess>
#include <QStandardPaths>
#include <QTcpSocket>
#include <QTemporaryDir>

#include <QtTest>

using namespace QtNats;

namespace {

// Clear of the port test_core's server uses.
constexpr quint16 serverPort = 4230;
const QUrl localServer(QStringLiteral("nats://localhost:%1").arg(serverPort));

Options optionsFor(const QUrl& url) {
    Options options;
    options.servers = {url};
    options.timeout = NatsTimeout{2000};
    return options;
}

// Runs a tool to completion in dir. Returns its output, or a null string if it fails.
QString run(const QString& program, const QStringList& arguments, const QString& dir) {
    QProcess process;
    process.setWorkingDirectory(dir);
    process.setProcessChannelMode(QProcess::MergedChannels);
    process.start(program, arguments);
    if (!process.waitForFinished(30000) || process.exitStatus() != QProcess::NormalExit || process.exitCode() != 0) {
        qWarning().noquote() << program << arguments.join(' ') << "failed:" << process.readAll();
        return {};
    }
    const QString output = QString::fromUtf8(process.readAll());
    return output.isNull() ? QStringLiteral("") : output;
}

QByteArray readFile(const QString& path) {
    QFile file(path);
    return file.open(QIODevice::ReadOnly) ? file.readAll() : QByteArray();
}

// A nats-server on serverPort with a configuration of its own, and a directory for its files.
class ConfiguredServer {
public:
    ~ConfiguredServer() { stop(); }

    [[nodiscard]] QString path(const QString& name) const { return m_dir.filePath(name); }

    // Returns whether it accepts connections within 5 s.
    [[nodiscard]] bool start(const QString& config) {
        QFile file(path(QStringLiteral("server.conf")));
        if (!file.open(QIODevice::WriteOnly | QIODevice::Truncate))
            return false;
        file.write(QStringLiteral("port: %1\n%2\n").arg(serverPort).arg(config).toUtf8());
        file.close();
        m_process.setWorkingDirectory(m_dir.path());
        m_process.start(QStringLiteral("nats-server"), {QStringLiteral("-c"), file.fileName()});
        if (!m_process.waitForStarted())
            return false;
        QElapsedTimer elapsed;
        elapsed.start();
        while (elapsed.elapsed() < 5000) {
            QTcpSocket probe;
            probe.connectToHost(QStringLiteral("127.0.0.1"), serverPort);
            if (probe.waitForConnected(200))
                return true;
            QTest::qWait(100);
        }
        return false;
    }

    void stop() {
        if (m_process.state() == QProcess::NotRunning)
            return;
        m_process.terminate();
        if (!m_process.waitForFinished(5000)) {
            m_process.kill();
            m_process.waitForFinished();
        }
    }

private:
    QTemporaryDir m_dir;
    QProcess m_process;
};

void expectConnectFails(const Options& options) {
    Client c;
    try {
        c.connectToServer(options);
    } catch (const Exception&) {
        return;
    }
    QFAIL("Connecting succeeded");
}

} // namespace

class AuthTestCase : public QObject {
    Q_OBJECT

private Q_SLOTS:
    void tokenHandlerGivesTheTokenForEachConnect();
    void tokenHandlerAndFixedTokenAreRefused();
    void userCredentialsAuthenticate();
    void inboxPrefixNamesReplySubjects();
    void serverCertificateIsVerified();
    void tlsHandshakeFirstServerNeedsTheOption();
};

void AuthTestCase::tokenHandlerGivesTheTokenForEachConnect() {
    ConfiguredServer server;
    QVERIFY(server.start(QStringLiteral("authorization { token: \"first\" }")));
    std::atomic<int> asked{0};
    std::atomic<bool> refreshed{false};
    Options options = optionsFor(localServer);
    options.maxReconnect = -1;
    options.reconnectWait = 200;
    options.tokenHandler = [&asked, &refreshed] {
        ++asked;
        return refreshed ? QByteArray("second") : QByteArray("first");
    };
    Client c;
    try {
        c.connectToServer(options);
    } catch (const Exception& e) {
        QFAIL(e.what());
    }
    QCOMPARE(asked.load(), 1);

    // As when a token expires: the server now wants a new one, which the reconnect gets from the handler.
    server.stop();
    QTRY_VERIFY_WITH_TIMEOUT(c.status() != ConnectionStatus::Connected, 5000);
    refreshed = true;
    QVERIFY(server.start(QStringLiteral("authorization { token: \"second\" }")));
    QTRY_COMPARE_WITH_TIMEOUT(c.status(), ConnectionStatus::Connected, 10000);
    QVERIFY(asked.load() >= 2);
}

void AuthTestCase::tokenHandlerAndFixedTokenAreRefused() {
    Options options = optionsFor(localServer);
    options.token = QStringLiteral("fixed");
    options.tokenHandler = [] { return QByteArray("handled"); };
    Client c;
    try {
        c.connectToServer(options);
        QFAIL("Connecting with a token and a token handler succeeded");
    } catch (const Exception& e) {
        QCOMPARE(e.errorCode, NATS_INVALID_ARG);
    }
}

void AuthTestCase::userCredentialsAuthenticate() {
    if (QStandardPaths::findExecutable(QStringLiteral("nsc")).isEmpty())
        QSKIP("Needs nsc in PATH to make the operator, account and user");
    ConfiguredServer server;
    const QStringList dirs{
        QStringLiteral("--config-dir"),
        server.path(QStringLiteral("nsc")),
        QStringLiteral("--data-dir"),
        server.path(QStringLiteral("stores")),
        QStringLiteral("--keystore-dir"),
        server.path(QStringLiteral("keys")),
    };
    const QString nsc = QStringLiteral("nsc");
    const QString dir = server.path(QString());
    // Newer nsc makes post-quantum keys by default, which cnats can't sign with.
    const QStringList ed25519{"--alg", "ed25519"};
    QVERIFY(!run(nsc, dirs + QStringList{"add", "operator", "--name", "test"} + ed25519, dir).isNull());
    QVERIFY(!run(nsc, dirs + QStringList{"add", "account", "--name", "app"} + ed25519, dir).isNull());
    QVERIFY(!run(nsc, dirs + QStringList{"add", "user", "--account", "app", "--name", "alice"} + ed25519, dir)
                 .isNull());
    const QString resolver = server.path(QStringLiteral("resolver.conf"));
    const QString creds = server.path(QStringLiteral("alice.creds"));
    QVERIFY(!run(nsc, dirs + QStringList{"generate", "config", "--mem-resolver", "--config-file", resolver}, dir)
                 .isNull());
    QVERIFY(!run(nsc,
                 dirs + QStringList{"generate", "creds", "--account", "app", "--name", "alice", "--output-file", creds},
                 dir)
                 .isNull());
    QVERIFY(server.start(QStringLiteral("include \"resolver.conf\"")));

    Options options = optionsFor(localServer);
    options.userCredentials = readFile(creds);
    QVERIFY(!options.userCredentials.isEmpty());
    Client c;
    try {
        c.connectToServer(options);
    } catch (const Exception& e) {
        QFAIL(e.what());
    }
    QVERIFY(c.ping());

    expectConnectFails(optionsFor(localServer));
}

void AuthTestCase::inboxPrefixNamesReplySubjects() {
    if (QStandardPaths::findExecutable(QStringLiteral("nats")).isEmpty())
        QSKIP("Needs the nats CLI in PATH for the responder");
    ConfiguredServer server;
    // As on a hub, alice may subscribe only to her own inboxes.
    QVERIFY(server.start(QStringLiteral(
        "authorization { users: ["
        "  { user: alice, password: pw, permissions: { publish: \">\", subscribe: \"_INBOX.alice.>\" } },"
        "  { user: service, password: pw }"
        "] }"
    )));
    QProcess responder;
    responder.start(
        QStringLiteral("nats"),
        {QStringLiteral("--server"),
         QStringLiteral("nats://service:pw@localhost:%1").arg(serverPort),
         QStringLiteral("reply"),
         QStringLiteral("service"),
         QStringLiteral("bla")}
    );
    QVERIFY(responder.waitForStarted());
    QTest::qWait(1000);

    Options options = optionsFor(localServer);
    options.user = QStringLiteral("alice");
    options.password = QStringLiteral("pw");
    {
        Client c;
        c.connectToServer(options);
        try {
            (void)c.request(Message("service", "foo"), NatsTimeout{1000});
            QFAIL("A request with the default inbox prefix got a reply");
        } catch (const Exception&) {
        }
    }
    options.inboxPrefix = QStringLiteral("_INBOX.alice");
    Client c;
    try {
        c.connectToServer(options);
        QCOMPARE(c.request(Message("service", "foo"), NatsTimeout{2000}).data, QByteArray("bla"));
    } catch (const Exception& e) {
        QFAIL(e.what());
    }
    QFuture<Message> asyncReply = c.asyncRequest(Message("service", "foo"), NatsTimeout{2000});
    QTRY_VERIFY_WITH_TIMEOUT(asyncReply.isFinished(), 5000);
    try {
        QCOMPARE(asyncReply.result().data, QByteArray("bla"));
    } catch (const Exception& e) {
        QFAIL(e.what());
    }
    responder.close();
    responder.waitForFinished();
}

namespace {

// Makes a CA (ca.pem) whose certificate for localhost (server.pem, server.key) the server presents, and an unrelated CA
// (other-ca.pem), in the server's directory.
bool makeCertificates(ConfiguredServer& server) {
    const QString dir = server.path(QString());
    const QString openssl = QStringLiteral("openssl");
    const auto makeCa = [&](const QString& name) {
        return !run(openssl,
                    {"req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "3650", "-subj", "/CN=" + name,
                     "-keyout", name + ".key", "-out", name + ".pem"},
                    dir)
                    .isNull();
    };
    if (!makeCa(QStringLiteral("ca")) || !makeCa(QStringLiteral("other-ca")))
        return false;
    QFile extensions(server.path(QStringLiteral("server.ext")));
    if (!extensions.open(QIODevice::WriteOnly))
        return false;
    extensions.write("subjectAltName=DNS:localhost\n");
    extensions.close();
    return !run(openssl,
                {"req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=localhost", "-keyout", "server.key", "-out",
                 "server.csr"},
                dir)
                .isNull()
        && !run(openssl,
                {"x509", "-req", "-in", "server.csr", "-CA", "ca.pem", "-CAkey", "ca.key", "-CAcreateserial", "-days",
                 "3650", "-extfile", "server.ext", "-out", "server.pem"},
                dir)
                .isNull();
}

QString tlsBlock(ConfiguredServer& server, const QString& extra = {}) {
    return QStringLiteral("tls {\n  cert_file: \"%1\"\n  key_file: \"%2\"\n  %3\n}")
        .arg(server.path(QStringLiteral("server.pem")), server.path(QStringLiteral("server.key")), extra);
}

} // namespace

void AuthTestCase::serverCertificateIsVerified() {
    if (QStandardPaths::findExecutable(QStringLiteral("openssl")).isEmpty())
        QSKIP("Needs openssl in PATH to make the certificates");
    ConfiguredServer server;
    QVERIFY(makeCertificates(server));
    QVERIFY(server.start(tlsBlock(server)));

    Options options = optionsFor(localServer);
    options.secure = true;
    options.allowReconnect = false;
    // cnats takes caFile as the certificates themselves.
    options.caFile = QString::fromUtf8(readFile(server.path(QStringLiteral("ca.pem"))));
    {
        Client c;
        try {
            c.connectToServer(options);
        } catch (const Exception& e) {
            QFAIL(e.what());
        }
        QVERIFY(c.ping());
    }

    // The certificate must name the host the client connects to, so a trusted certificate for another host is refused.
    Options otherName = options;
    otherName.servers = {QUrl(QStringLiteral("nats://127.0.0.1:%1").arg(serverPort))};
    expectConnectFails(otherName);

    // A certificate from a CA the client doesn't trust, as from a server impersonating the real one.
    options.caFile = QString::fromUtf8(readFile(server.path(QStringLiteral("other-ca.pem"))));
    expectConnectFails(options);
}

// Such a server sends nothing until the client has started TLS, so a client waiting for its greeting times out.
void AuthTestCase::tlsHandshakeFirstServerNeedsTheOption() {
    if (QStandardPaths::findExecutable(QStringLiteral("openssl")).isEmpty())
        QSKIP("Needs openssl in PATH to make the certificates");
    ConfiguredServer server;
    QVERIFY(makeCertificates(server));
    QVERIFY(server.start(tlsBlock(server, QStringLiteral("handshake_first: true"))));

    Options options = optionsFor(localServer);
    options.secure = true;
    options.allowReconnect = false;
    options.caFile = QString::fromUtf8(readFile(server.path(QStringLiteral("ca.pem"))));
    expectConnectFails(options);

    options.tlsHandshakeFirst = true;
    options.secure = false;
    Client c;
    try {
        c.connectToServer(options);
    } catch (const Exception& e) {
        QFAIL(e.what());
    }
    QVERIFY(c.ping());
}

QTEST_GUILESS_MAIN(AuthTestCase)
#include "test_auth.moc"
