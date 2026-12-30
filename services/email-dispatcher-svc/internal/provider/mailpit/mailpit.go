package mailpit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"mime/quotedprintable"
	"net"
	"net/smtp"
	"net/textproto"
	"strings"
	"time"

	"hookrelay/pkg/events"
	"hookrelay/services/email-dispatcher-svc/internal/provider"
)

type Mailpit struct{ Address string }

func (Mailpit) Name() string { return "mailpit" }

func (m Mailpit) Send(ctx context.Context, msg provider.Message) (provider.SendResult, error) {
	result := provider.SendResult{ProviderName: m.Name()}
	if !events.UUID(msg.IdempotencyKey) || !events.Address(msg.From) || len(msg.To) == 0 ||
		strings.ContainsAny(msg.Subject, "\r\n") {
		return result, m.classify(errors.New("invalid SMTP message"), true)
	}
	for _, to := range msg.To {
		if !events.Address(to) {
			return result, m.classify(errors.New("invalid SMTP address"), true)
		}
	}
	id := "<" + msg.IdempotencyKey + "@hookrelay.local>"
	data, err := render(msg, id)
	if err != nil {
		return result, m.classify(err, true)
	}
	if err := m.send(ctx, msg, data); err != nil {
		return result, m.classify(err, false)
	}
	result.MessageID = id
	result.StatusCode = 250
	return result, nil
}

func (m Mailpit) classify(err error, permanent bool) error {
	failure := &provider.Error{Kind: provider.ErrTemporary, Provider: m.Name()}
	var smtpErr *textproto.Error
	if errors.As(err, &smtpErr) {
		failure.StatusCode = smtpErr.Code
		permanent = smtpErr.Code >= 500
	}
	if permanent {
		failure.Kind = provider.ErrPermanent
	}
	return failure
}

func (m Mailpit) send(ctx context.Context, msg provider.Message, data []byte) error {
	host, _, err := net.SplitHostPort(m.Address)
	if err != nil {
		return err
	}
	var dialer net.Dialer
	conn, err := dialer.DialContext(ctx, "tcp", m.Address)
	if err != nil {
		return err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	defer stop()
	if deadline, ok := ctx.Deadline(); ok {
		if err := conn.SetDeadline(deadline); err != nil {
			return err
		}
	}
	client, err := smtp.NewClient(conn, host)
	if err != nil {
		return err
	}
	defer client.Close()
	if err := client.Mail(msg.From); err != nil {
		return err
	}
	for _, to := range msg.To {
		if err := client.Rcpt(to); err != nil {
			return err
		}
	}
	writer, err := client.Data()
	if err != nil {
		return err
	}
	if _, err := writer.Write(data); err != nil {
		return err
	}
	return writer.Close()
}

func render(msg provider.Message, id string) ([]byte, error) {
	var buffer bytes.Buffer
	fmt.Fprintf(&buffer, "From: %s\r\nTo: %s\r\nSubject: %s\r\nDate: %s\r\nMessage-ID: %s\r\nMIME-Version: 1.0\r\n",
		msg.From, strings.Join(msg.To, ", "), mime.QEncoding.Encode("UTF-8", msg.Subject),
		time.Now().Format(time.RFC1123Z), id)
	if msg.TextBody == "" || msg.HTMLBody == "" {
		contentType, content := "text/plain", msg.TextBody
		if msg.HTMLBody != "" {
			contentType, content = "text/html", msg.HTMLBody
		}
		fmt.Fprintf(&buffer, "Content-Type: %s; charset=UTF-8\r\nContent-Transfer-Encoding: quoted-printable\r\n\r\n", contentType)
		err := quoted(&buffer, content)
		return buffer.Bytes(), err
	}
	parts := multipart.NewWriter(&buffer)
	fmt.Fprintf(&buffer, "Content-Type: multipart/alternative; boundary=%q\r\n\r\n", parts.Boundary())
	for _, part := range []struct{ mediaType, content string }{{"text/plain", msg.TextBody}, {"text/html", msg.HTMLBody}} {
		output, err := parts.CreatePart(textproto.MIMEHeader{
			"Content-Type": {part.mediaType + "; charset=UTF-8"}, "Content-Transfer-Encoding": {"quoted-printable"},
		})
		if err != nil {
			return nil, err
		}
		if err := quoted(output, part.content); err != nil {
			return nil, err
		}
	}
	err := parts.Close()
	return buffer.Bytes(), err
}

func quoted(out io.Writer, content string) error {
	writer := quotedprintable.NewWriter(out)
	if _, err := writer.Write([]byte(content)); err != nil {
		return err
	}
	return writer.Close()
}
