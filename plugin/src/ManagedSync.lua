-- One serial worker owns managed source application. No socket callback or
-- toolbar action can race a controller's hold/reconnect barrier.
local HttpService = game:GetService("HttpService")
local CoreGui = game:GetService("CoreGui")
local RunService = game:GetService("RunService")
local ApiContext = require(script.Parent.ApiContext)
local ServeSession = require(script.Parent.ServeSession)

local ManagedSync = {}
ManagedSync.__index = ManagedSync
ManagedSync.build = require(script.Parent.ManagedBuild)

function ManagedSync.validate(request)
	if type(request) ~= "table" or request.protocolVersion ~= 1 then
		return false, "unsupported managed sync protocol"
	end
	if request.kind == "status" then
		return true
	end
	if request.kind ~= "attach" and request.kind ~= "detach" and request.kind ~= "reconnect" then
		return false, "unsupported managed sync operation"
	end
	if request.abandon ~= nil and (request.kind ~= "detach" or type(request.abandon) ~= "boolean") then
		return false, "abandon is only valid for explicit detach"
	end
	for _, key in { "bindingId", "expectedSessionId", "controllerToken" } do
		if type(request[key]) ~= "string" or #request[key] == 0 or #request[key] > 256 then
			return false, "invalid " .. key
		end
	end
	if request.kind ~= "detach" then
		-- Studio 0.751 (December 2026) refuses an HttpService request to a literal loopback IP
		-- ("Request to private/reserved IP addresses is not allowed") and allows `localhost`.
		local url = request.baseUrl
		if
			type(url) ~= "string"
			or not (string.match(url, "^http://localhost:%d+$") or string.match(url, "^http://127%.0%.0%.1:%d+$"))
		then
			return false, "managed Rojo requires an explicit loopback URL"
		end
	end
	return true
end

function ManagedSync.new(canAttach)
	local self = setmetatable({
		active = false,
		busy = false,
		closed = false,
		nonce = HttpService:GenerateGUID(false),
		state = "detached",
		canAttach = canAttach,
	}, ManagedSync)
	-- A copied/saved marker is never usable. Runtime-only endpoint and nonce.
	local old = CoreGui:FindFirstChild("__RbxmuxRojoControlV1")
	if old then
		self.closed = true
		self.state = "error"
		self.error = "another Rojo managed bridge is already loaded"
		return self
	end
	local control = Instance.new("BindableFunction")
	control.Name = "__RbxmuxRojoControlV1"
	control.Archivable = false
	control.OnInvoke = function(request)
		return self:control(request)
	end
	control.Parent = CoreGui
	self.controlInstance = control
	task.spawn(function()
		while not self.closed do
			if self.command then
				local command = self.command
				self.command = nil
				local ok, err = pcall(function()
					self:execute(command)
				end)
				if not ok then
					self.state = "error"
					self.error = tostring(err)
				end
				self.busy = false
			elseif self.active and self.sync then
				local ok, err = pcall(function()
					self:tick()
				end)
				if not ok then
					self.state = "error"
					self.error = tostring(err)
				end
			end
			task.wait(0.2)
		end
	end)
	return self
end

function ManagedSync:snapshot()
	return {
		protocolVersion = 1,
		pluginBuild = ManagedSync.build,
		pluginNonce = self.nonce,
		state = self.state,
		busy = self.busy,
		error = self.error,
		sync = self.status,
	}
end

function ManagedSync:control(request)
	local valid, err = ManagedSync.validate(request)
	if not valid then
		return { protocolVersion = 1, error = err }
	end
	if request.kind == "status" then
		return self:snapshot()
	end
	if self.busy then
		return { protocolVersion = 1, error = "managed sync command already pending" }
	end
	if self.active then
		if
			request.bindingId ~= self.request.bindingId
			or (request.kind ~= "reconnect" and request.expectedSessionId ~= self.request.expectedSessionId)
			or request.controllerToken ~= self.request.controllerToken
		then
			return { protocolVersion = 1, error = "stale managed Studio binding" }
		end
		if request.kind == "attach" then
			if request.baseUrl ~= self.request.baseUrl then
				return { protocolVersion = 1, error = "attach arguments conflict" }
			end
			return self:snapshot()
		end
	elseif request.kind ~= "attach" then
		return { protocolVersion = 1, error = "no managed Studio binding" }
	end
	if request.kind == "attach" and not self.canAttach() then
		return { protocolVersion = 1, error = "ordinary Rojo session is already active" }
	end
	self.error = nil
	self.busy = true
	self.command = table.clone(request)
	return self:snapshot()
end

function ManagedSync:call(operation, useController, extra, targetRequest)
	local request = targetRequest or self.request
	local body = {
		protocolVersion = 1,
		requestId = HttpService:GenerateGUID(false),
		sessionId = request.expectedSessionId,
		bindingId = request.bindingId,
		pluginNonce = self.nonce,
	}
	if extra then
		for key, value in extra do
			body[key] = value
		end
	end
	-- Credentials live only in plugin memory and headers, never attributes or logs.
	local response = HttpService:RequestAsync({
		Url = request.baseUrl .. "/api/agent/v1/" .. operation,
		Method = "POST",
		Headers = {
			["Content-Type"] = "application/json",
			Authorization = "Bearer " .. (if useController then request.controllerToken else self.pluginToken),
		},
		Body = HttpService:JSONEncode(body),
	})
	local result = HttpService:JSONDecode(response.Body)
	if not response.Success then
		error(result.error or "managed Rojo request failed")
	end
	if
		result.protocolVersion ~= 1
		or result.sessionId ~= request.expectedSessionId
		or result.requestId ~= body.requestId
	then
		error("managed Rojo identity changed")
	end
	return result
end

function ManagedSync:execute(request)
	if request.kind == "detach" or request.kind == "reconnect" then
		if not request.abandon and self.status and self.status.hold then
			error("source hold prevents detach or reconnect")
		end
		if request.kind == "reconnect" and request.expectedSessionId ~= self.request.expectedSessionId then
			-- A controller may explicitly replace its dead server. Authenticate the
			-- new UUID before abandoning the old client; never infer this from a
			-- changed port response or require the dead server to detach itself.
			local replacement = self:call("status", true, nil, request)
			if replacement.hold then
				error("replacement source hold prevents reconnect")
			end
		elseif not request.abandon then
			-- The existing server rejects detach while held, before local changes.
			self:call("detach", true)
		end
		-- abandon=true is detach-only and requires the retained controller
		-- capability. The owner must first prove its server exited; this serial
		-- teardown never releases a live hold or starts source application.
		if self.sync then
			self.sync:stop()
			self.sync = nil
		end
		self.active = false
		self.state = "detached"
		self.status = nil
		self.pluginToken = nil
		self.error = nil
		if request.kind == "detach" then
			return
		end
		self.nonce = HttpService:GenerateGUID(false)
	end
	self.request = request
	self.active = true
	self.state = "connecting"
	self.status = self:call("bind", true, { pluginBuild = ManagedSync.build })
	self.pluginToken = self.status.pluginToken
	self.status.pluginToken = nil
	local api = ApiContext.new(request.baseUrl)
	api.__headers = { Authorization = "Bearer " .. self.pluginToken }
	api.__expectedSessionId = request.expectedSessionId
	local sync = ServeSession.new({ apiContext = api, twoWaySync = false })
	sync.__managed = true
	sync:setConfirmCallback(function()
		return "Accept"
	end)
	self.sync = sync
	self.initialApplied = false
	local ok, info = api:connect():await()
	if not ok then
		error(tostring(info))
	end
	self.info = info
	self:tick()
end

function ManagedSync:tick()
	local status = self:call("status", false)
	self.status = status
	if status.sourceError then
		error(status.sourceError)
	end
	-- The server pins its entire DOM while held. A not-yet-quiescent hold lets
	-- this worker finish the pinned revision; afterwards no apply can occur.
	if status.appliedRevision ~= status.revision or status.appliedDigest ~= status.digest then
		if not RunService:IsEdit() then
			error("Source changed during Play; stop Play before synchronizing")
		end
		local promise = if self.initialApplied
			then self.sync:applyManagedChanges()
			else self.sync:__initialSync(self.info)
		local ok, snapshot = promise:await()
		if not ok then
			error(tostring(snapshot))
		end
		if type(snapshot.agentRevision) ~= "number" or type(snapshot.agentDigest) ~= "string" then
			error("server omitted managed source revision")
		end
		self.initialApplied = true
		self.status = self:call("ack", false, { revision = snapshot.agentRevision, digest = snapshot.agentDigest })
	end
	if self.status.hold and not self.status.hold.quiescent then
		self.status = self:call(
			"ack",
			false,
			{ revision = self.status.revision, digest = self.status.digest, leaseId = self.status.hold.leaseId }
		)
	end
	self.error = nil
	self.state = "applied"
end

function ManagedSync:destroy()
	self.closed = true
	if self.controlInstance then
		self.controlInstance:Destroy()
	end
	if self.sync then
		self.sync:stop()
	end
	-- Never release the server's hold because the plugin/agent disappeared.
end

return ManagedSync
