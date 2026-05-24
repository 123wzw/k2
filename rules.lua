local json = require("json")

function decide(topic, payload)
    local data = json.decode(payload)
    if data == nil then
        return "forward", topic
    end

    if data.type == "temperature" and data.value > 50 then
        return "database", nil
    end

    if data.type == "humidity" then
        return "both", topic
    end

    return "forward", topic
end
