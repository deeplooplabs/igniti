// Package topicbridge provides explicit, thin bridges between igniti.Topic and
// messaging.
//
// The package is intentionally small: it adapts payload encoding/decoding and
// delivery handoff, but it does not make the two models equivalent. It provides
// two directions:
//
//   - Forward subscribes to an igniti.Topic at assembly time and forwards each
//     event through a *messaging.Publisher. The publisher's encoder and publish
//     middleware apply. Failures are reported through WithPublishError or the
//     default error log; they cannot be returned to igniti.Topic.Publish, which
//     returns no error and does not report handler completion.
//   - Handler returns a messaging.HandlerFunc that decodes a message payload
//     into T and publishes it to an igniti.Topic. Decode errors are returned as
//     ordinary handler errors, so Retry, ErrorHandler, and DLQ policies apply.
//     Delivery into the Topic after a successful decode is fire-and-forget:
//     handler errors and panics inside the Topic are not visible to messaging,
//     and an acknowledgement does not mean those handlers succeeded.
//
// Forward subscribes before Run starts; the Topic accepts subscription only
// while its Emitter is open, and subscribing to an already sealed Emitter is a
// no-op. Emitter sealing happens when app.stopped is published, after closers
// (including *messaging.Publishers) have already run, so app.stopped cannot be
// forwarded to a Publisher closed by Run. Prefer bridging custom Topics rather
// than framework lifecycle Topics.
package topicbridge
