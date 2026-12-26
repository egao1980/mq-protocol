(defpackage #:mq-protocol
  (:use #:cl)
  (:nicknames #:stack-mq)
  (:export #:mq-error
           #:mq-error-message
           #:mq-error-backend
           #:mq-connection-error
           #:mq-nack-error
           #:mq-nack-error-message-object

           #:mq-message
           #:mq-message-p
           #:make-mq-message
           #:mq-message-key
           #:mq-message-payload
           #:mq-message-headers
           #:mq-message-delivery-tag
           #:mq-message-redelivered-p
           #:mq-message-exchange
           #:mq-message-topic

           #:mq-capabilities
           #:mq-capabilities-p
           #:make-mq-capabilities
           #:mq-capability-publish-p
           #:mq-capability-subscribe-p
           #:mq-capability-poll-p
           #:mq-capability-ack-p
           #:mq-capability-nack-p
           #:mq-capability-transaction-p
           #:mq-capability-delivery-semantics
           #:mq-capability-supported-p

           #:mq-backend
           #:*mq-backend*
           #:mq-backend-capabilities

           #:publish
           #:subscribe
           #:unsubscribe
           #:poll-messages
           #:ack
           #:nack
           #:begin-mq-transaction
           #:commit-mq-transaction
           #:rollback-mq-transaction
           #:with-mq-transaction

           #:mq-subscription
           #:mq-subscription-p
           #:mq-subscription-destination
           #:mq-subscription-handler
           #:mq-subscription-tag

           #:in-memory-mq-backend
           #:make-in-memory-mq-backend
           #:use-in-memory-mq-backend

           #:mq-adapter
           #:mq-adapter-backend
           #:make-mq-adapter
           #:make-mq-catalogue
           #:register-mq-backend))

(in-package #:mq-protocol)
