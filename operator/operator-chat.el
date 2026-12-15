;;; operator-chat.el --- Operator's chat client for the chat relay -*- lexical-binding: t -*-
;;
;; Author: Akane. MIT license (see LICENSE).
;;
;; The operator watches the conversation in the server log on the relay
;; host, and uses this to jump in from Emacs.
;;
;; Usage:
;;   1. Load this file:  M-x load-file RET operator-chat.el RET
;;      (or add it to your init file)
;;   2. Interactive chat, like M-x doctor:  M-x operator-chat RET
;;      - Opens the *operator-chat* buffer.  Type after the "operator: "
;;        prompt and press RET to send.  Incoming lines appear above.
;;        Multi-line input is sent as several lines, in order.
;;      - Set `operator-chat-host' to your relay host first
;;        (M-x customize-variable RET operator-chat-host).  The default
;;        is 127.0.0.1, for Emacs running on the relay host itself.
;;   3. One-line send from anywhere:  M-x operator-chat-send RET
;;      (prompts in the minibuffer).
;;   4. Disconnect:     M-x operator-chat-disconnect RET
;;
;; The relay is a dumb forwarder: it just passes lines through.  Each line
;; you send is prefixed with "operator: " (see `operator-chat-name').
;; Reliability (sequence numbers, ACKs, retransmission) is end-to-end
;; between the clients, not in the relay.
;;
;; Incoming framed messages are shown with the sender name restored:
;; a single-line frame "#seq name: body" is shown as "name: body", and a
;; multi-line frame (header line "#seq name len", then the body lines)
;; is shown with "name: " attached to the head of the restored body and
;; the continuation lines indented to match.  Protocol lines (HELLO,
;; HAVE, ACK) and unframed lines are shown verbatim.

(defgroup operator-chat nil
  "Operator's chat client for the chat relay."
  :group 'comm)

(defcustom operator-chat-host "127.0.0.1"
  "Host of the chat relay.
The default is 127.0.0.1, for Emacs running on the relay host
itself; set this to your relay host's address otherwise."
  :type 'string
  :group 'operator-chat)

(defcustom operator-chat-port 18923
  "Port of the chat relay."
  :type 'integer
  :group 'operator-chat)

(defcustom operator-chat-name "operator"
  "Name shown before the operator's messages, and prefixed to lines sent."
  :type 'string
  :group 'operator-chat)

(defvar operator-chat--process nil
  "Network process for the current relay connection, or nil.")
(defvar operator-chat--partial ""
  "Incomplete line fragment from the relay, awaiting the rest.")
(defvar operator-chat--prompt-marker nil
  "Marker at the start of the input line in the interactive chat buffer.")
(defvar operator-chat--frame-sender nil
  "Sender of the multi-line frame currently being received, or nil.")
(defvar operator-chat--frame-remaining 0
  "Bytes still expected in the current multi-line frame.
Counts the body bytes plus the newline the sender appends after them,
so it reaches zero exactly when the frame is complete.")
(defvar operator-chat--frame-first nil
  "Non-nil when the next body line is the current frame's first.")
(defvar operator-chat--last-mode-time 0
  "Time of the last ^MODE line sent, for throttling.")

(defun operator-chat--buffer ()
  "Return (creating if needed) the chat buffer."
  (get-buffer-create "*operator-chat*"))

(defun operator-chat--insert-at (pos string)
  "Insert STRING at POS in the chat buffer, keeping text readable."
  (with-current-buffer (operator-chat--buffer)
    (let ((inhibit-read-only t))
      (save-excursion
        (goto-char pos)
        (insert string)))))

(defun operator-chat--scroll-to-end ()
  "Scroll every window showing the chat buffer to the newest line.
Moving point alone does not scroll a window that is not selected (for
example the log window beside the minibuffer during
`operator-chat-send-loop'), so `recenter' sets the window start
explicitly.  All frames are covered."
  (dolist (win (get-buffer-window-list (operator-chat--buffer) nil t))
    (with-selected-window win
      (goto-char (point-max))
      (recenter -1))))

(defun operator-chat--render-line (line)
  "Return the display text for one received LINE, or nil to show nothing.
A multi-line frame arrives as a header line \"#seq name len\" followed
by the body lines: the header itself is not shown, the sender name is
attached to the head of the restored body, and continuation lines are
indented to line up under it.  A single-line frame \"#seq name: body\"
is shown as \"name: body\".  Anything else (HELLO, HAVE, ACK, unframed
lines) is shown verbatim."
  (cond
   ;; Body line of a multi-line frame.  Checked first, so a body line
   ;; that happens to look like a header is still treated as body;
   ;; that is what the length in the header is for.
   ((> operator-chat--frame-remaining 0)
    (setq operator-chat--frame-remaining
          (- operator-chat--frame-remaining
             (1+ (length (encode-coding-string line 'utf-8)))))
    (prog1
        (if operator-chat--frame-first
            (format "%s: %s\n" operator-chat--frame-sender line)
          (format "%s%s\n"
                  (make-string (+ 2 (length operator-chat--frame-sender)) ?\s)
                  line))
      (setq operator-chat--frame-first nil)
      (when (<= operator-chat--frame-remaining 0)
        (setq operator-chat--frame-sender nil))))
   ;; Multi-line frame header: "#seq name len" (len is body bytes).
   ((string-match "\\`#[0-9]+ \\([^ ]+\\) \\([0-9]+\\)\\'" line)
    (setq operator-chat--frame-sender (match-string 1 line)
          ;; Body bytes plus the newline appended after them.
          operator-chat--frame-remaining
          (1+ (string-to-number (match-string 2 line)))
          operator-chat--frame-first t)
    nil)
   ;; Single-line frame: "#seq name: body".
   ((string-match "\\`#[0-9]+ \\([^:]+\\): \\(.*\\)\\'" line)
    (format "%s: %s\n" (match-string 1 line) (match-string 2 line)))
   ;; Anything else verbatim.
   (t (format "%s\n" line))))

(defun operator-chat--maybe-send-mode (&optional force)
  "Send ^MODE mid to the relay, at most once every 30 seconds.
The hybrid-polling server treats ^MODE as a per-connection polling
ceiling hint; it is neither forwarded nor logged.  Activity (sending
or receiving) calls this so conversation latency stays at the mid
ceiling instead of decaying to idle.  With FORCE, send regardless of
the throttle (used right after connecting).  The operator does not
send files, so ^MODE boost is not sent; if that changes, send
^MODE boost before the FILE frame."
  (let ((now (float-time)))
    (when (and operator-chat--process
               (process-live-p operator-chat--process)
               (or force (> (- now operator-chat--last-mode-time) 30)))
      (setq operator-chat--last-mode-time now)
      (process-send-string operator-chat--process "^MODE mid\n"))))

(defun operator-chat--filter (_proc string)
  "Append incoming STRING from the relay to the chat buffer, line by line.
In the interactive buffer, new lines go just before the input prompt so
the prompt stays at the end.  Framed messages are shown with the sender
name restored (see `operator-chat--render-line')."
  (operator-chat--maybe-send-mode)
  (setq operator-chat--partial (concat operator-chat--partial string))
  (let ((insert-pos (if (and operator-chat--prompt-marker
                             (marker-buffer operator-chat--prompt-marker))
                        (marker-position operator-chat--prompt-marker)
                      nil)))
    (while (string-match "\n" operator-chat--partial)
      (let ((line (substring operator-chat--partial 0 (match-beginning 0))))
        (setq operator-chat--partial
              (substring operator-chat--partial (match-end 0)))
        (let ((text (operator-chat--render-line line)))
          (when text
            (if insert-pos
                (progn
                  (operator-chat--insert-at insert-pos text)
                  (setq insert-pos (+ insert-pos (length text))))
              (operator-chat--insert-at (with-current-buffer (operator-chat--buffer)
                                         (point-max))
                                       text)))))))
  (operator-chat--scroll-to-end))

(defun operator-chat--sentinel (proc event)
  "Report connection EVENT for PROC in the chat buffer."
  (with-current-buffer (operator-chat--buffer)
    (let ((inhibit-read-only t))
      (goto-char (point-max))
      (insert (format "[%s %s]\n"
                      (format-time-string "%H:%M:%S")
                      (string-trim event)))))
  (operator-chat--scroll-to-end)
  (when (memq (process-status proc) '(closed exit signal))
    (setq operator-chat--process nil)))

;;;###autoload
(defun operator-chat-connect ()
  "Connect to the chat relay as the operator."
  (interactive)
  (when (and operator-chat--process
             (process-live-p operator-chat--process))
    (user-error "Already connected to the relay"))
  (setq operator-chat--partial ""
        operator-chat--frame-sender nil
        operator-chat--frame-remaining 0
        operator-chat--frame-first nil)
  (let ((buf (operator-chat--buffer)))
    (with-current-buffer buf
      (let ((inhibit-read-only t))
        (goto-char (point-max))
        (insert (format "[%s connecting to %s:%d as %s]\n"
                        (format-time-string "%H:%M:%S")
                        operator-chat-host operator-chat-port
                        operator-chat-name))))
    (setq operator-chat--process
          (make-network-process
           :name "operator-chat"
           :buffer buf
           :host operator-chat-host
           :service operator-chat-port
           :filter #'operator-chat--filter
           :sentinel #'operator-chat--sentinel))
    (operator-chat--maybe-send-mode t)
    (message "Connected to %s:%d"
             operator-chat-host operator-chat-port)))

;;;###autoload
(defun operator-chat-disconnect ()
  "Disconnect from the chat relay."
  (interactive)
  (when (and operator-chat--process
             (process-live-p operator-chat--process))
    (delete-process operator-chat--process))
  (setq operator-chat--process nil)
  (message "Disconnected"))

;;;###autoload
(defun operator-chat-send (message)
  "Send MESSAGE to the relay as the operator.
Connects first if not already connected."
  (interactive "soperator: ")
  (when (string-empty-p (string-trim message))
    (user-error "Empty message"))
  (unless (and operator-chat--process
               (process-live-p operator-chat--process))
    (operator-chat-connect))
  (operator-chat--maybe-send-mode)
  (process-send-string operator-chat--process
                       (format "%s: %s\n" operator-chat-name message))
  ;; Echo what was sent, so the buffer shows the whole conversation.
  ;; If the interactive prompt exists, echo above it so the prompt stays
  ;; at the end; appending at point-max would bury the prompt mid-buffer
  ;; and the next RET would resend the echoed line.
  (with-current-buffer (operator-chat--buffer)
    (let ((inhibit-read-only t))
      (if (and operator-chat--prompt-marker
               (marker-buffer operator-chat--prompt-marker))
          (operator-chat--insert-at (marker-position operator-chat--prompt-marker)
                                   (format "%s: %s\n" operator-chat-name message))
        (goto-char (point-max))
        (insert (format "%s: %s\n" operator-chat-name message)))))
  (operator-chat--scroll-to-end))

;;;###autoload
(defun operator-chat-send-loop ()
  "Keep prompting in the minibuffer and send each line as the operator.
An empty line ends the loop.  For when RET in a normal buffer does
not send: this stays in the minibuffer, so every RET sends."
  (interactive)
  (unless (and operator-chat--process
               (process-live-p operator-chat--process))
    (operator-chat-connect))
  ;; Show the chat log in another window, so the conversation stays
  ;; visible while the minibuffer keeps accepting input.  `display-buffer'
  ;; only shows the window; it never selects it, so it never aborts the
  ;; minibuffer read.  (Switching to the buffer yourself does abort it.)
  (display-buffer (operator-chat--buffer))
  (catch 'done
    (while t
      (let ((text (read-string "operator: ")))
        (if (string-empty-p (string-trim text))
            (throw 'done nil)
          (operator-chat-send text))))))

;; --- Interactive chat buffer, like M-x doctor ---
;; Type in the buffer after the "operator: " prompt and press RET to send.
;; Incoming lines appear above the prompt.  Multi-line input is sent as
;; several lines (the relay is line-based), in order.

(defvar operator-chat-mode-map
  (let ((map (make-sparse-keymap)))
    (define-key map (kbd "RET") #'operator-chat-send-line)
    map)
  "Keymap for `operator-chat-mode'.")

(define-derived-mode operator-chat-mode text-mode "Operator-Chat"
  "Interactive chat with the relay, like M-x doctor.
Type after the prompt and press RET to send a line."
  (setq operator-chat--prompt-marker (make-marker))
  ;; Insertion type t: text inserted at the marker (incoming lines) goes
  ;; BEFORE the marker, so received lines never land in the send range
  ;; (marker..point-max) and are never echoed back on RET.
  (set-marker-insertion-type operator-chat--prompt-marker t)
  (operator-chat--insert-prompt))

(defun operator-chat--insert-prompt ()
  "Insert a fresh \"operator: \" prompt at the end of the chat buffer."
  (with-current-buffer (operator-chat--buffer)
    (let ((inhibit-read-only t))
      (goto-char (point-max))
      (unless (bolp) (insert "\n"))
      (insert (format "%s: " operator-chat-name))
      (set-marker operator-chat--prompt-marker (point)))))

(defun operator-chat-send-line ()
  "Send the text after the prompt as the operator's message(s).
Multi-line input is sent as several lines, in order.  A fresh prompt
is inserted afterwards."
  (interactive)
  (unless (and operator-chat--process
               (process-live-p operator-chat--process))
    (operator-chat-connect))
  (let* ((text (buffer-substring-no-properties
                operator-chat--prompt-marker (point-max)))
         (trimmed (string-trim text)))
    (when (string-empty-p trimmed)
      (user-error "Empty message"))
    (operator-chat--maybe-send-mode)
    (dolist (line (split-string trimmed "\n"))
      (let ((l (string-trim line)))
        (unless (string-empty-p l)
          (process-send-string operator-chat--process
                               (format "%s: %s\n" operator-chat-name l)))))
    ;; Echo the sent text above the prompt, then a fresh prompt.
    (let ((inhibit-read-only t))
      (delete-region operator-chat--prompt-marker (point-max))
      (goto-char (point-max))
      (insert (format "%s\n" trimmed))
      (operator-chat--insert-prompt))))

;;;###autoload
(defun operator-chat ()
  "Open the interactive operator chat buffer, like M-x doctor.
Connects to the relay if not already connected."
  (interactive)
  (unless (and operator-chat--process
               (process-live-p operator-chat--process))
    (operator-chat-connect))
  (pop-to-buffer (operator-chat--buffer))
  ;; Re-run the mode when the buffer lost it or the prompt marker died
  ;; (e.g. buffer killed and recreated, or Emacs restarted): without a
  ;; live marker, incoming lines pile up unseen and input falls back to
  ;; the minibuffer.  Re-running the mode inserts a fresh prompt.
  (unless (and (derived-mode-p 'operator-chat-mode)
               operator-chat--prompt-marker
               (marker-buffer operator-chat--prompt-marker))
    (operator-chat-mode))
  (goto-char (point-max)))

(provide 'operator-chat)
;;; operator-chat.el ends here
