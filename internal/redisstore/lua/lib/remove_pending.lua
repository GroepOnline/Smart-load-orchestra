local function remove_pending(pending, job_id)
  for i = 1, #pending do
    if pending[i].id == job_id then
      table.remove(pending, i)
      return true
    end
  end
  return false
end
