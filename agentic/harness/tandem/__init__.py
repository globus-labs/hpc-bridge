"""The Tandem Fault A/B: one batch of work over two facilities, with two faults in the middle, done by one agent (`flat`)
or by one that gives its parts to agents of its own (`hierarchical`).

    server.py, worker.py   the two programs of the task, planted at facility A and at facility B
    cell.py                the task itself: the prompt, the faults, the checks of what a run left, and the scenarios
                           (scenarios/value/ab_tandem_*.py)
    script.py              both arms played by a script in place of a model (operators/scripted_model.py): the proof, for
                           $0, that the cells can be done and are graded right

What the runs add up to is checks/wave3c_eval.py's. How to run them is in agentic/README.md, "The Tandem Fault A/B"."""
