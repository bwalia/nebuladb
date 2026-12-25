-- NebulaDB website enquiries in OpsAPI: the `nebuladb` workspace and its published enquiry form.
-- Run through seed-enquiries.sh. Safe to re-run: an existing workspace or form is left as it is, so edits
-- made in the dashboard are kept. Everything happens in one transaction; mode "dry-run" rolls it back.
local db = require("lapis.db")
local NamespaceQueries = require("queries.NamespaceQueries")
local FormQueries = require("queries.FormQueries")
local LeadNotify = require("queries.CrmLeadNotificationQueries")

local SLUG, TITLE = "nebuladb", "NebulaDB enquiry"

local function read_file(p)
    local f = assert(io.open(p), "missing " .. p)
    local s = f:read("*a"); f:close()
    return (s:gsub("%s+$", ""))
end
local OWNER = read_file("/tmp/nebuladb-seed/owner"):lower()
local DRY = read_file("/tmp/nebuladb-seed/mode") ~= "apply"

local function one(sql, ...) return (db.query(sql, ...) or {})[1] end
local function options(list)
    local out = {}
    for i, o in ipairs(list) do out[i] = { value = o[1], label = o[2] } end
    return out
end

-- The operator running this seed acts for the workspace's owner (as lib/forms/shop-forms.lua does).
local AUTH = { has_permission = function() return true end, can_assign_roles = function() return true end }

db.query("BEGIN")
local ok, res = pcall(function()
    db.query("SELECT pg_advisory_xact_lock(hashtext('nebuladb-seed'))")
    local owner = assert(one("SELECT id, uuid FROM users WHERE lower(email) = ? AND active::text IN ('true', 't')", OWNER),
        "the owner has no active OpsAPI account")

    local made_ns = false
    local ns = one("SELECT * FROM namespaces WHERE slug = ?", SLUG)
    if not ns then
        local created, err = NamespaceQueries.createWithOwner(owner.id, {
            name = "NebulaDB", slug = SLUG, project_code = "business",
            description = "Enquiries from nebuladb.net",
        })
        assert(created, err)
        ns = one("SELECT * FROM namespaces WHERE slug = ?", SLUG)
        made_ns = true
        -- The form emails the owner about every response, so the separate new-lead alert would be a duplicate.
        -- No confirmation to the sender: it repeats their message, so strangers could use it to send spam.
        LeadNotify.upsert(ns.id, { notify_admin = false, send_confirmation = false, telegram_enabled = false })
    end
    assert(tonumber(ns.owner_user_id) == tonumber(owner.id), "workspace " .. SLUG .. " belongs to someone else")

    local made_form = false
    local form = one("SELECT uuid, public_id, status FROM forms WHERE namespace_id = ? AND title = ? "
        .. "AND deleted_at IS NULL ORDER BY id LIMIT 1", ns.id, TITLE)
    if not form then
        local f, err = FormQueries.create(ns.id, owner.uuid, {
            title = TITLE,
            description = "Sent from nebuladb.net/contact.html",
            targets = { "lead" },
            settings = {
                notify_emails = { OWNER }, notify_in_app = true,
                success_message = "Thank you. We have your enquiry and will reply by email.",
            },
            fields = {
                { type = "name", key = "name", label = "Your name", required = true },
                { type = "email", key = "email", label = "Work email", required = true },
                { type = "short_text", key = "company", label = "Organisation", maps_to = "company" },
                { type = "single_select", key = "topic", label = "Topic", required = true, options = options({
                    { "enterprise", "Enterprise contract and SLA" }, { "multi-region", "Multi-region and XDCR" },
                    { "licence", "Commercial licence" }, { "use-case", "My use case" },
                    { "question", "Another question" } }) },
                { type = "single_select", key = "regions", label = "Regions", options = options({
                    { "1", "One" }, { "2", "Two" }, { "3+", "Three or more" } }) },
                { type = "single_select", key = "data_size", label = "Data size", options = options({
                    { "under-1m", "Under 1 million documents" }, { "1m-10m", "1 to 10 million documents" },
                    { "over-10m", "Over 10 million documents" } }) },
                { type = "long_text", key = "message", label = "Message", required = true, maps_to = "notes" },
            },
        }, AUTH, os.getenv("FRONTEND_URL"))
        assert(f, err)
        local p, perr = FormQueries.publish(ns.id, f.uuid, owner.uuid, AUTH, { in_tx = true })
        assert(p, perr)
        form = one("SELECT uuid, public_id, status FROM forms WHERE uuid = ?", f.uuid)
        made_form = true
    end
    return { ns = ns, made_ns = made_ns, form = form, made_form = made_form }
end)

if not ok then
    db.query("ROLLBACK")
    print("FAILED, nothing changed: " .. tostring(res))
    return
end
db.query(DRY and "ROLLBACK" or "COMMIT")
print((DRY and "DRY RUN, rolled back" or "APPLIED") .. ": workspace " .. res.ns.slug .. (res.made_ns and " created" or " kept")
    .. "; form " .. res.form.public_id .. " (" .. res.form.status .. ")" .. (res.made_form and " created" or " kept"))
