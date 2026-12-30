function __dsterm_prompt --on-event fish_prompt
  # fish_postexec does not run for the initial shell prompt. Emitting D from
  # fish_prompt gives attached clients a reliable first-prompt/ready signal,
  # then continues reporting the previous command's exit status at each prompt.
  printf '\033]633;D;%s\033\\' $status
end
