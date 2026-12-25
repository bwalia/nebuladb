/* nebuladb.net/contact.html: sends the enquiry to the published form in the OpsAPI `nebuladb` workspace
 * (deploy/opsapi/seed-enquiries.lua). The form's address is public by design; there is no key here. */
(function () {
  "use strict";

  var form = document.getElementById("enquiry");
  if (!form || !window.fetch) return;

  var api = form.dataset.api;
  var MIN_AGE = 2500; // the server treats anything sent within 2 s of the token as a bot
  var byId = function (id) { return document.getElementById(id); };
  var button = byId("enquiry-send");
  var error = byId("enquiry-error");
  var FIELDS = ["name", "email", "company", "topic", "regions", "data_size", "message"];
  var token = null;
  var tokenAt = 0;
  var startedAt = Date.now();
  // One key per enquiry, so a retry after a lost reply is stored once.
  var key = Array.prototype.map.call(crypto.getRandomValues(new Uint8Array(16)), function (b) {
    return ("0" + b.toString(16)).slice(-2);
  }).join("");

  // /contact.html?topic=multi-region preselects a topic
  var topic = byId("topic");
  var wanted = new URLSearchParams(location.search).get("topic");
  Array.prototype.forEach.call(topic.options, function (o) {
    if (o.value === wanted) topic.value = wanted;
  });

  function setToken(value) { token = value; tokenAt = Date.now(); }

  function loadToken() {
    return fetch(api, { credentials: "omit" }).then(function (r) {
      if (!r.ok) throw new Error("form " + r.status);
      return r.json();
    }).then(function (j) { setToken(j.data.render_token); });
  }

  function wait(ms) { return new Promise(function (done) { setTimeout(done, Math.max(0, ms)); }); }

  function answers() {
    var out = {};
    FIELDS.forEach(function (k) {
      var v = byId(k).value.trim();
      if (v) out[k] = v;
    });
    return out;
  }

  function send(again) {
    return (token ? Promise.resolve() : loadToken())
      .then(function () { return wait(MIN_AGE - (Date.now() - tokenAt)); })
      .then(function () {
        return fetch(api + "/submissions", {
          method: "POST",
          credentials: "omit",
          headers: { "Content-Type": "application/json", "Idempotency-Key": key },
          body: JSON.stringify({
            answers: answers(),
            render_token: token,
            _hp: byId("website_hp").value,
            context: { page_url: location.href, referrer: document.referrer, duration_ms: Date.now() - startedAt }
          })
        });
      })
      .then(function (r) {
        return r.json().catch(function () { return {}; }).then(function (j) {
          // The page was open for over a day: the reply carries a fresh token.
          if (r.status === 409 && j.code === "reload" && !again) {
            setToken(j.render_token);
            return send(true);
          }
          return { status: r.status, body: j };
        });
      });
  }

  function clearErrors() {
    error.hidden = true;
    FIELDS.forEach(function (k) { byId(k).removeAttribute("aria-invalid"); });
  }

  function fail(message, fields) {
    var first = null;
    FIELDS.forEach(function (k) {
      if (fields && fields[k]) {
        byId(k).setAttribute("aria-invalid", "true");
        if (!first) first = k;
      }
    });
    error.textContent = first ? byId(first + "-label").textContent + ": " + fields[first] : message;
    error.hidden = false;
    if (first) byId(first).focus();
  }

  form.addEventListener("submit", function (e) {
    e.preventDefault();
    if (button.disabled) return;
    clearErrors();
    button.disabled = true;
    button.textContent = "Sending…";
    send(false).then(function (res) {
      if (res.status === 201 || res.status === 200) {
        form.hidden = true;
        var done = byId("enquiry-done");
        done.hidden = false;
        done.focus();
        return;
      }
      if (res.status === 400) fail("Please check your answers and try again.", res.body.errors);
      else if (res.status === 429) fail("Too many attempts. Please wait a minute and try again.");
      else fail("We couldn't send your enquiry. Your answers are still here, so please try again shortly.");
    }).catch(function () {
      fail("We couldn't reach our server. Your answers are still here, so please check your connection and try again.");
    }).then(function () {
      button.disabled = false;
      button.textContent = "Send enquiry";
    });
  });

  button.disabled = false;
  loadToken().catch(function () { /* tried again on submit */ });
})();
